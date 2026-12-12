// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! The membership operations of a group: adding a replica, removing one,
//! replacing a damaged one, and completing a change that is recorded as
//! begun.

use crate::mgmt::{Error, Result, ServerClient};
use crate::GroupMembershipSnapshot;
use crowdb_protocol::key::KvReplicaKey;
use crowdb_protocol::kv_membership::{canonical_members, GroupMember, GroupMembership, GroupMembershipState};
use crowdb_protocol::mgmt::{AddStoreRequest, RemoteReplicaInfo, StepDownRequest};

use super::change_progress::{no_progress, ChangeProgress, ChangeStep, Reporter};
use super::replica_rollback::ReplicaRollback;
use super::{
    already_absent, group_wiring, publication, replica_join, replica_rollback, rpc_endpoint_for_store,
    server_client, MembershipContext,
};

// ── replica ─────────────────────────────────────────────────────

/// Refresh transport addresses without changing replica IDs or voting flags.
///
/// # Errors
/// Fails when current membership or a peer endpoint is unavailable.
pub async fn refresh_node_endpoints(ctx: &MembershipContext, node_id: u64) -> Result<()> {
    let groups: std::collections::BTreeSet<_> = ctx
        .sysmd()
        .list_all_replicas()
        .await?
        .into_iter()
        .filter(|replica| replica.node_id == node_id)
        .map(|replica| (replica.store_id, replica.group_id))
        .collect();
    for (sid, gid) in groups {
        let replicas = ctx.sysmd().list_replicas_in_group(sid, gid).await?;
        let members: Vec<_> = replicas
            .iter()
            .map(|replica| (replica.node_id, replica.replica_id))
            .collect();
        let resolved = group_wiring::resolve(ctx, sid, &members).await?;
        for (index, (client, _)) in resolved.iter().enumerate() {
            let remotes: Vec<_> = replicas
                .iter()
                .zip(&resolved)
                .enumerate()
                .filter(|(peer, _)| *peer != index)
                .map(|(_, (replica, (_, endpoint)))| RemoteReplicaInfo {
                    replica_id: replica.replica_id,
                    endpoint: endpoint.clone(),
                    voting: replica.voting,
                })
                .collect();
            client.add_remote_replicas(sid, gid, &remotes).await?;
        }
    }
    Ok(())
}

/// The management client of the node, with the store created on it when
/// the node did not hold it. Returns whether the store was created.
///
/// # Errors
/// Fails when the store is not recorded or the node refuses to create it.
pub async fn ensure_replica_store(
    ctx: &MembershipContext,
    store_id: u64,
    node_id: u64,
) -> Result<(ServerClient, bool)> {
    let client = server_client(ctx, node_id).await?;

    // Check if the target node already hosts this store via sysdata.
    let target_has_store = ctx
        .sysmd()
        .get_store(store_id)
        .await?
        .ok_or_else(|| Error::NotFound {
            kind: "store".into(),
            id: store_id.to_string(),
        })?
        .node_ids
        .contains(&node_id);

    let created_store_on_target = if target_has_store {
        false
    } else {
        // Create the store on the target node. If it already exists
        // (race with another concurrent add_replica), the 409 is
        // safe to ignore — the store is there either way.
        let store_req = AddStoreRequest { store_id, port: None };
        match client.add_store(&store_req).await {
            Ok(_) => true,
            Err(e) if e.to_string().contains("409") => false,
            Err(e) => {
                return Err(Error::UpstreamRpc {
                    node_id: node_id.to_string(),
                    status: format!("create local store: {e}"),
                });
            }
        }
    };
    Ok((client, created_store_on_target))
}

/// Add a replica to an existing group on a target node. Creates a local
/// `PxGroup` on the target, registers the new replica as a remote on
/// every existing peer, and registers every peer as a remote on the new
/// replica. Rolls back on partial failure.
///
/// # Errors
/// Returns an error if the group or node is not found, or any RPC fails.
pub async fn add_replica(ctx: &MembershipContext, store_id: u64, group_id: u64, node_id: u64) -> Result<u64> {
    let plan = plan_add_replica(ctx, store_id, group_id, node_id).await?;
    run_add_replica(ctx, &plan, &no_progress).await
}

/// An addition that passed its checks: the node the replica goes to and the
/// id Group 0 gave it. Nothing of the group has changed yet.
#[derive(Debug, Clone)]
pub struct PlannedAddition {
    pub store_id: u64,
    pub group_id: u64,
    pub node_id: u64,
    pub replica_id: u64,
    existing: Vec<crowdb_protocol::common::ReplicaValue>,
    /// The boundary the last membership change fixed.
    fixed: Option<u64>,
    /// The change is recorded already: a coordinator stopped after it wrote
    /// `Installing`, and this addition takes the change up.
    resumed: bool,
}

/// Check that a replica can be added to the group on `node_id` and take
/// its id from Group 0. [`run_add_replica`] carries the addition out.
///
/// # Errors
/// Returns [`Error::NotFound`] if the group does not exist and
/// [`Error::Conflict`] if the node already holds a replica of it.
pub async fn plan_add_replica(
    ctx: &MembershipContext,
    store_id: u64,
    group_id: u64,
    node_id: u64,
) -> Result<PlannedAddition> {
    plan_addition(ctx, store_id, group_id, node_id, None).await
}

/// Check that a replica can be added to the group on `node_id`, as far as
/// Group 0 tells at once. Nothing is taken from Group 0 and nothing of the
/// group changes: a console checks an addition this way before it submits
/// it, and whoever carries the addition out checks again.
///
/// # Errors
/// As [`plan_add_replica`].
pub async fn check_add_replica(
    ctx: &MembershipContext,
    store_id: u64,
    group_id: u64,
    node_id: u64,
) -> Result<()> {
    check_addition(ctx, store_id, group_id, node_id).await.map(|_| ())
}

/// An addition that passed its checks: the members of the group, its
/// membership record, and the id of the replica that a change recorded as
/// begun adds on the node.
struct CheckedAddition {
    existing: Vec<crowdb_protocol::common::ReplicaValue>,
    recorded: Option<GroupMembershipSnapshot>,
    resumed: Option<u64>,
}

async fn check_addition(
    ctx: &MembershipContext,
    store_id: u64,
    group_id: u64,
    node_id: u64,
) -> Result<CheckedAddition> {
    // Resolve existing replicas from group-0 sysdata.
    let mut existing = ctx.sysmd().list_replicas_in_group(store_id, group_id).await?;
    if existing.is_empty() {
        return Err(Error::NotFound {
            kind: "group".into(),
            id: format!("{store_id}/{group_id}"),
        });
    }
    let recorded = ctx
        .membership()
        .read(store_id, group_id)
        .await
        .map_err(Error::from)?;
    // A change that is recorded and not completed names the members it
    // leads to. The replica it adds on this node is not a member yet: this
    // addition is that change, taken up again under the replica's id.
    let resumed = recorded.as_ref().and_then(|recorded| {
        let GroupMembershipState::Installing { previous_members } = &recorded.record().installation else {
            return None;
        };
        recorded
            .record()
            .members
            .iter()
            .find(|member| {
                member.node_id == node_id
                    && !previous_members
                        .iter()
                        .any(|previous| previous.replica_id == member.replica_id)
            })
            .map(|member| member.replica_id)
    });
    if let Some(id) = resumed {
        existing.retain(|replica| replica.replica_id != id);
    }
    if existing.iter().any(|replica| replica.node_id == node_id) {
        return Err(Error::Conflict {
            kind: "replica on node".into(),
            id: node_id.to_string(),
        });
    }
    Ok(CheckedAddition {
        existing,
        recorded,
        resumed,
    })
}

/// As [`plan_add_replica`]; `given` is an id Group 0 already gave out for
/// this replica.
async fn plan_addition(
    ctx: &MembershipContext,
    store_id: u64,
    group_id: u64,
    node_id: u64,
    given: Option<u64>,
) -> Result<PlannedAddition> {
    let CheckedAddition {
        existing,
        recorded,
        resumed,
    } = check_addition(ctx, store_id, group_id, node_id).await?;
    let new_rid = if let Some(id) = resumed.or(given) {
        id
    } else {
        // Group 0 gives the id: two additions made at once get two ids.
        // It is above every id the group uses, and above the id of a
        // replica the node holds with a damaged journal: that replica lost
        // what it promised, and the node refuses its id itself.
        let used = existing
            .iter()
            .map(|r| r.replica_id)
            .chain(
                recorded
                    .iter()
                    .flat_map(|recorded| &recorded.record().members)
                    .map(|member| member.replica_id),
            )
            // A node that does not answer here fails the join below.
            .chain(
                damaged_replica_on(ctx, node_id, store_id, group_id)
                    .await
                    .unwrap_or(None),
            )
            .max()
            .unwrap_or(0);
        let floor = used.checked_add(1).ok_or_else(|| Error::Validation {
            field: "replica_id".into(),
            message: "replica identity space is exhausted".into(),
        })?;
        ctx.membership()
            .allocate_replica_id(store_id, group_id, floor)
            .await
            .map_err(Error::from)?
    };
    Ok(PlannedAddition {
        store_id,
        group_id,
        node_id,
        replica_id: new_rid,
        existing,
        fixed: recorded.and_then(|membership| membership.record().boundary_slot),
        resumed: resumed.is_some(),
    })
}

/// Carry out a planned addition: create the replica, let it catch up as a
/// non-voting member, record the change and promote it. `progress` is told
/// each step and what it waits for. Returns the new replica's id.
///
/// # Errors
/// Returns the failure of the step that stopped the addition. Before the
/// change is recorded the replica is rolled back; after that it stays and
/// the same addition is repeated.
#[allow(clippy::too_many_lines)]
pub async fn run_add_replica(
    ctx: &MembershipContext,
    plan: &PlannedAddition,
    progress: ChangeProgress<'_>,
) -> Result<u64> {
    let (store_id, group_id, node_id, new_rid) =
        (plan.store_id, plan.group_id, plan.node_id, plan.replica_id);
    let existing = &plan.existing;
    let fixed = plan.fixed;
    let promoting = Reporter::new(ChangeStep::Promoting, progress);
    // Resolve every existing peer before changing the target's local state.
    let members: Vec<_> = existing.iter().map(|r| (r.node_id, r.replica_id)).collect();
    let peers = group_wiring::resolve(ctx, store_id, &members).await?;
    // Everything the install needs of the members is resolved here, before
    // the change is recorded: nothing is read from Group 0 while they install.
    let mut member_clients: Vec<(u64, ServerClient)> = existing
        .iter()
        .zip(&peers)
        .map(|(replica, (client, _))| (replica.replica_id, client.clone()))
        .collect();
    if plan.resumed {
        return resume_addition(ctx, plan, member_clients, promoting).await;
    }
    // The snapshot the new replica imports must cover the boundary the last
    // membership change fixed: that change did not wait for it to be decided.
    if let Some(boundary) = fixed {
        let preparing = Reporter::new(ChangeStep::Preparing, progress);
        replica_join::decided_through(&peers, store_id, group_id, boundary, preparing).await?;
    }
    let (source, source_boundary) = replica_join::source(&peers, store_id, group_id).await?;

    let system_join = store_id == 0 && group_id == 0;
    let (client, created_store_on_target) = if system_join {
        (server_client(ctx, node_id).await?, false)
    } else {
        ensure_replica_store(ctx, store_id, node_id).await?
    };

    let mut rollback = ReplicaRollback {
        ctx,
        store_id,
        group_id,
        replica_id: new_rid,
        target_node: node_id,
        remove_store: created_store_on_target,
        wired_peers: Vec::new(),
    };
    let req = crowdb_protocol::mgmt::JoinGroupRequest {
        replica_id: new_rid,
        peer_endpoint: source,
        bootstrap: if system_join {
            replica_join::bootstrap(ctx).await?
        } else {
            None
        },
        membership_boundary_slot: source_boundary,
    };
    let joining = Reporter::new(ChangeStep::Joining, progress);
    joining.say(&format!("creating replica {new_rid} on node {node_id}"));
    let started = match client.join_group(store_id, group_id, &req).await {
        Ok(started) => started,
        Err(error) => {
            let original = Error::UpstreamRpc {
                node_id: node_id.to_string(),
                status: format!("create local group: {error}"),
            };
            // Only remove a store created by this operation. A failed request on
            // a pre-existing store may refer to a group we do not own.
            return Err(if created_store_on_target {
                rollback.fail(original).await
            } else {
                original
            });
        }
    };
    let from = match started.start {
        crowdb_protocol::mgmt::JoinStart::Snapshot => "starts from a snapshot",
        crowdb_protocol::mgmt::JoinStart::LocalTree => "starts from its local Tree",
        crowdb_protocol::mgmt::JoinStart::AlreadyJoined => "had joined, and is",
    };
    joining.say(&format!(
        "replica {new_rid} on node {node_id} {from} at slot {}",
        started.start_slot
    ));

    // Step 2: Register the new replica as a remote on every existing peer.
    let Some(new_endpoint) = rpc_endpoint_for_store(ctx, node_id, store_id).await else {
        return Err(rollback
            .fail(Error::NodeUnreachable {
                node_id: node_id.to_string(),
                reason: "could not determine crowdb-rpc endpoint".into(),
            })
            .await);
    };
    let new_remote = RemoteReplicaInfo {
        replica_id: new_rid,
        endpoint: new_endpoint,
        voting: false,
    };
    let mut requested_members = existing
        .iter()
        .map(|replica| GroupMember {
            replica_id: replica.replica_id,
            node_id: replica.node_id,
            endpoint: replica.endpoint.clone(),
            voting: replica.voting,
        })
        .collect::<Vec<_>>();
    requested_members.push(GroupMember {
        replica_id: new_rid,
        node_id,
        endpoint: new_remote.endpoint.clone(),
        // The record describes the completed target membership. It is
        // written once the replica, wired non-voting below, has caught up.
        voting: true,
    });
    for (existing_replica, (peer_client, _)) in existing.iter().zip(&peers) {
        // A lost response may still have applied the remote on this peer.
        rollback.wired_peers.push(existing_replica.node_id);
        if let Err(e) = peer_client
            // A learner does not change quorum. Keep the current physical
            // epoch until the caught-up member is promoted to the successor.
            .add_remote_replicas(store_id, group_id, std::slice::from_ref(&new_remote))
            .await
        {
            return Err(rollback
                .fail(Error::UpstreamRpc {
                    node_id: existing_replica.node_id.to_string(),
                    status: format!("wire new replica on peer: {e}"),
                })
                .await);
        }
    }

    // Step 3: Register every existing peer as a remote on the new replica.
    // It stays in the members' membership epoch, where it catches up; the
    // next epoch is installed on it with the others, at its promotion.
    let existing_remotes: Vec<RemoteReplicaInfo> = existing
        .iter()
        .zip(&peers)
        .map(|(replica, (_, endpoint))| RemoteReplicaInfo {
            replica_id: replica.replica_id,
            endpoint: endpoint.clone(),
            voting: true,
        })
        .collect();
    if !existing_remotes.is_empty() {
        if let Err(e) = client
            .add_remote_replicas(store_id, group_id, &existing_remotes)
            .await
        {
            return Err(rollback
                .fail(Error::UpstreamRpc {
                    node_id: node_id.to_string(),
                    status: format!("wire existing peers on new replica: {e}"),
                })
                .await);
        }
    }

    let catching_up = Reporter::new(ChangeStep::CatchingUp, progress);
    if let Err(error) = replica_join::catch_up(&client, store_id, group_id, new_rid, fixed, catching_up).await
    {
        return Err(rollback.fail(error).await);
    }
    // The change is recorded only now. Creating, importing and catching up
    // are what fails, and a failure before this point leaves Group 0
    // without a record of the change: any other change can begin.
    let installing = match begin_membership_change(
        ctx,
        store_id,
        group_id,
        existing,
        requested_members,
        &member_clients,
        promoting,
    )
    .await
    {
        Ok(installing) => installing,
        Err(error) => {
            // Once `Installing` is written a change is completed, never
            // undone: only a change that certainly did not begin is
            // rolled back. Otherwise the replica stays and the same
            // change is retried.
            return Err(if change_not_begun(ctx, &rollback, &error).await {
                rollback.fail(error).await
            } else {
                error
            });
        }
    };
    let expected_epoch = installing.record().epoch;
    let boundary = installing.record().boundary_slot;
    // Once promotion starts, a lost response may already have changed quorum.
    // Preserve the caught-up replica and retry; deleting it would break voters.
    replica_join::promote(
        &member_clients,
        &client,
        store_id,
        group_id,
        &new_remote,
        (expected_epoch, boundary),
        promoting,
    )
    .await?;
    // Record only after snapshot/WAL catch-up and voting promotion. The
    // group that changed elects a leader now; when it is Group 0 itself,
    // these writes are repeated until it has one.
    member_clients.push((new_rid, client));
    replica_join::group_zero_write(
        "record the new replica",
        &member_clients,
        store_id,
        group_id,
        promoting,
        || record_replica(ctx, &installing, new_rid, node_id),
    )
    .await?;
    replica_join::finish_change(ctx, &installing, &member_clients, promoting).await?;
    Ok(new_rid)
}

/// Take up an addition whose change is recorded as `Installing`: the
/// replica had caught up when the record was written, and some members may
/// have installed the next epoch. The group has no leader while its
/// members are in two epochs, so nothing here waits for one, and nothing
/// is registered again: a registration without the epoch would turn a
/// remote that already votes back. The installs are repeated, which a
/// member that has installed answers as done, and the records are written.
async fn resume_addition(
    ctx: &MembershipContext,
    plan: &PlannedAddition,
    mut member_clients: Vec<(u64, ServerClient)>,
    promoting: Reporter<'_>,
) -> Result<u64> {
    let (store_id, group_id, node_id, new_rid) =
        (plan.store_id, plan.group_id, plan.node_id, plan.replica_id);
    let conflict = || Error::Conflict {
        kind: "logical membership installation".into(),
        id: format!("{store_id}/{group_id}"),
    };
    let installing = ctx
        .membership()
        .read(store_id, group_id)
        .await
        .map_err(Error::from)?
        .filter(|recorded| {
            matches!(
                recorded.record().installation,
                GroupMembershipState::Installing { .. }
            )
        })
        .ok_or_else(conflict)?;
    let member = installing
        .record()
        .members
        .iter()
        .find(|member| member.replica_id == new_rid && member.node_id == node_id)
        .ok_or_else(conflict)?;
    let new_remote = RemoteReplicaInfo {
        replica_id: new_rid,
        endpoint: member.endpoint.clone(),
        voting: false,
    };
    let client = server_client(ctx, node_id).await?;
    let install = (installing.record().epoch, installing.record().boundary_slot);
    replica_join::promote(
        &member_clients,
        &client,
        store_id,
        group_id,
        &new_remote,
        install,
        promoting,
    )
    .await?;
    member_clients.push((new_rid, client));
    replica_join::group_zero_write(
        "record the new replica",
        &member_clients,
        store_id,
        group_id,
        promoting,
        || record_replica(ctx, &installing, new_rid, node_id),
    )
    .await?;
    replica_join::finish_change(ctx, &installing, &member_clients, promoting).await?;
    Ok(new_rid)
}

/// Whether the change that adds `rollback`'s replica certainly is not
/// recorded in Group 0 after `begin_membership_change` failed with `error`.
async fn change_not_begun(ctx: &MembershipContext, rollback: &ReplicaRollback<'_>, error: &Error) -> bool {
    // Lost on its condition, or refused before it was sent because the
    // record no longer allows this change: these were not written. Any
    // other failure of the Group 0 client may still be applied.
    if let Error::KvClient(inner) = error {
        use crate::Error as Kv;
        if !matches!(inner, Kv::MembershipConflict { .. } | Kv::SysdataDecode { .. }) {
            return false;
        }
    }
    let Ok(current) = ctx.membership().read(rollback.store_id, rollback.group_id).await else {
        return false;
    };
    !current.is_some_and(|current| {
        current
            .record()
            .members
            .iter()
            .any(|member| member.replica_id == rollback.replica_id && member.node_id == rollback.target_node)
    })
}

/// Record a new replica in group-0 sysdata.
pub(super) async fn record_replica(
    ctx: &MembershipContext,
    installing: &GroupMembershipSnapshot,
    replica_id: u64,
    node_id: u64,
) -> Result<()> {
    let record = installing.record();
    let value = publication::replica_value(record.store_id, record.group_id, replica_id, node_id);
    publication::replica(ctx, &value, installing).await
}

/// The replica id a node holds for a group it does not run because the
/// replica's journal is damaged.
async fn damaged_replica_on(
    ctx: &MembershipContext,
    node_id: u64,
    store_id: u64,
    group_id: u64,
) -> Result<Option<u64>> {
    let stores = server_client(ctx, node_id).await?.topology().await?;
    Ok(stores
        .iter()
        .filter(|store| store.store_id == store_id)
        .flat_map(|store| &store.damaged_groups)
        .find(|damaged| damaged.group_id == group_id)
        .map(|damaged| damaged.replica_id))
}

/// What a removal does on the node of the replica it removes.
#[derive(Clone, Copy, PartialEq, Eq)]
enum RemovedReplica {
    /// The replica runs: it steps down first and its group is deleted.
    Running,
    /// The node does not run the replica, its journal is damaged. The node
    /// deletes what it holds of the group, keeping the journal renamed.
    DamagedDiscard,
    /// As above, but the node is left as it is: a new replica joins there.
    DamagedKeep,
    /// The node does not answer and is not asked: the replica is not told
    /// to step down and its group stays where it is. The members that stay
    /// stop answering it once they have installed the epoch without it.
    Unreachable,
}

/// Remove a replica: deregister from peers, delete local group, step
/// down if it was the leader. A replica its node reports as damaged is
/// removed without the step-down: it does not run.
///
/// # Errors
/// Returns [`Error::NotFound`] if the replica does not exist.
pub async fn remove_replica(
    ctx: &MembershipContext,
    store_id: u64,
    group_id: u64,
    replica_id: u64,
) -> Result<()> {
    remove_replica_reporting(ctx, store_id, group_id, replica_id, &no_progress).await
}

/// As [`remove_replica`]; `progress` is told each step and what it waits for.
///
/// # Errors
/// As [`remove_replica`].
pub async fn remove_replica_reporting(
    ctx: &MembershipContext,
    store_id: u64,
    group_id: u64,
    replica_id: u64,
    progress: ChangeProgress<'_>,
) -> Result<()> {
    let replicas = ctx.sysmd().list_replicas_in_group(store_id, group_id).await?;
    let Some(target) = replicas.iter().find(|r| r.replica_id == replica_id) else {
        // A removal that is recorded and not completed no longer names the
        // replica among the members: this removal is that change.
        if let Some((installing, target)) = recorded_removal(ctx, store_id, group_id, replica_id).await? {
            return resume_removal(ctx, &installing, &target, progress).await;
        }
        // Not a member: it may be a replica an addition left non-voting.
        return remove_joining_replica(ctx, store_id, group_id, replica_id, &replicas).await;
    };
    // A node that does not answer is found out by the step-down below.
    let damaged = damaged_replica_on(ctx, target.node_id, store_id, group_id)
        .await
        .is_ok_and(|damaged| damaged == Some(replica_id));
    let removed = if damaged {
        RemovedReplica::DamagedDiscard
    } else {
        RemovedReplica::Running
    };
    remove_member(ctx, store_id, group_id, replica_id, removed, progress).await
}

/// Check that `replica_id` can be removed from the group, as far as Group 0
/// and the nodes tell at once: it is a member, or the replica a removal
/// recorded as begun takes out, or a replica an addition left non-voting.
/// Nothing changes. A console checks a removal this way before it submits
/// it.
///
/// # Errors
/// Returns [`Error::NotFound`] if the group has no such replica.
pub async fn check_remove_replica(
    ctx: &MembershipContext,
    store_id: u64,
    group_id: u64,
    replica_id: u64,
) -> Result<()> {
    let replicas = ctx.sysmd().list_replicas_in_group(store_id, group_id).await?;
    if replicas.iter().any(|replica| replica.replica_id == replica_id) {
        return Ok(());
    }
    if recorded_removal(ctx, store_id, group_id, replica_id)
        .await?
        .is_some()
    {
        return Ok(());
    }
    find_joining_replica(ctx, store_id, group_id, replica_id, &replicas)
        .await
        .map(|_| ())
}

/// Check that `replica_id` can be removed from the group without its
/// node: Group 0 names it as a member, or the change the group has
/// recorded as begun adds or removes it. No node is asked. A console
/// checks such a removal this way before it submits it.
///
/// # Errors
/// Returns [`Error::NotFound`] if Group 0 names no such replica.
pub async fn check_remove_unreachable_replica(
    ctx: &MembershipContext,
    store_id: u64,
    group_id: u64,
    replica_id: u64,
) -> Result<()> {
    let replicas = ctx.sysmd().list_replicas_in_group(store_id, group_id).await?;
    if replicas.iter().any(|replica| replica.replica_id == replica_id) {
        return Ok(());
    }
    let recorded = ctx.membership().read(store_id, group_id).await?;
    let named = recorded.is_some_and(|recorded| {
        let record = recorded.record();
        let before = match &record.installation {
            GroupMembershipState::Installing { previous_members } => previous_members.as_slice(),
            GroupMembershipState::Ready => &[],
        };
        record
            .members
            .iter()
            .chain(before)
            .any(|member| member.replica_id == replica_id)
    });
    if named {
        return Ok(());
    }
    Err(Error::NotFound {
        kind: "replica".into(),
        id: replica_id.to_string(),
    })
}

/// Where a replica that is no member of its group is held: the members
/// that hold it as a non-voting remote, and the node that runs it.
struct JoiningReplica {
    holders: Vec<ServerClient>,
    target: Option<ServerClient>,
}

/// Find a replica that an addition left behind before its promotion: the
/// members hold it as a non-voting remote and no membership record names
/// it. Every member is asked.
async fn find_joining_replica(
    ctx: &MembershipContext,
    store_id: u64,
    group_id: u64,
    replica_id: u64,
    members: &[crowdb_protocol::common::ReplicaValue],
) -> Result<JoiningReplica> {
    let recorded = ctx.membership().read(store_id, group_id).await?;
    if recorded.is_some_and(|recorded| {
        recorded
            .record()
            .members
            .iter()
            .any(|member| member.replica_id == replica_id)
    }) {
        return Err(Error::Conflict {
            kind: "replica of a membership change in progress".into(),
            id: replica_id.to_string(),
        });
    }
    let mut holders = Vec::new();
    for member in members {
        let client = server_client(ctx, member.node_id).await?;
        let remotes = client.list_remote_replicas(store_id, group_id).await?;
        match remotes.iter().find(|remote| remote.replica_id == replica_id) {
            Some(remote) if remote.voting => {
                return Err(Error::Validation {
                    field: "replica_id".into(),
                    message: format!(
                        "replica {} holds replica {replica_id} as a voting member",
                        member.replica_id
                    ),
                });
            }
            Some(_) => holders.push(client),
            None => {}
        }
    }
    // Its node runs a kv-server and reports the group with this replica,
    // non-voting. The store record does not tell: it names a node once a
    // replica on it has become a member.
    let nodes = ctx.kv_server_nodes().await?;
    let mut target = None;
    for node_id in nodes {
        if members.iter().any(|member| member.node_id == node_id) {
            continue;
        }
        let Ok(client) = server_client(ctx, node_id).await else {
            continue;
        };
        let Ok(stores) = client.topology().await else {
            continue;
        };
        let hosts = stores
            .iter()
            .filter(|store| store.store_id == store_id)
            .flat_map(|store| &store.groups)
            .any(|group| {
                group.group_id == group_id
                    && group.local_replica_id == replica_id
                    && !group.local_replica.voting
            });
        if hosts {
            target = Some(client);
            break;
        }
    }
    if holders.is_empty() && target.is_none() {
        return Err(Error::NotFound {
            kind: "replica".into(),
            id: replica_id.to_string(),
        });
    }
    Ok(JoiningReplica { holders, target })
}

/// Delete a replica that an addition left behind before its promotion: the
/// members hold it as a non-voting remote and no membership record names
/// it. The members drop the remote and its node deletes the group. This is
/// no membership change: no epoch is installed. A node that does not answer
/// keeps its group; the members still drop the remote.
async fn remove_joining_replica(
    ctx: &MembershipContext,
    store_id: u64,
    group_id: u64,
    replica_id: u64,
    members: &[crowdb_protocol::common::ReplicaValue],
) -> Result<()> {
    // Every member is asked before anything is removed.
    let JoiningReplica { holders, target } =
        find_joining_replica(ctx, store_id, group_id, replica_id, members).await?;
    // The id of a replica that leaves the group is not given out again.
    ctx.membership()
        .retire_replica_id(store_id, group_id, replica_id)
        .await?;
    for client in &holders {
        if replica_rollback::remove_non_voting_remote(client, store_id, group_id, replica_id).await? {
            return Err(Error::Conflict {
                kind: "replica promoted meanwhile".into(),
                id: replica_id.to_string(),
            });
        }
    }
    if let Some(client) = target {
        if let Err(error) = client.remove_replica(store_id, group_id, replica_id).await {
            if !already_absent(&error) {
                return Err(error);
            }
        }
    }
    Ok(())
}

/// Replace a replica whose journal its node found damaged: remove it from
/// the group, then add a new replica under another id on the same node.
/// Returns the new replica id.
///
/// The two steps are two membership changes. When the second fails the
/// group is left without the damaged replica; adding a replica to the node
/// completes the replacement.
///
/// # Errors
/// Returns [`Error::NotFound`] if the replica does not exist and
/// [`Error::Validation`] if its node does not report it damaged or it is the
/// group's only replica. Without a leader among the other replicas the
/// replacement does not start.
pub async fn replace_damaged_replica(
    ctx: &MembershipContext,
    store_id: u64,
    group_id: u64,
    replica_id: u64,
) -> Result<u64> {
    let plan = plan_replace_damaged_replica(ctx, store_id, group_id, replica_id).await?;
    run_replace_damaged_replica(ctx, &plan, &no_progress).await
}

/// A replacement that passed its checks: the damaged replica, its node and
/// the id Group 0 gave the replica that replaces it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PlannedReplacement {
    pub store_id: u64,
    pub group_id: u64,
    pub replaced_id: u64,
    pub node_id: u64,
    pub replica_id: u64,
}

/// Check that `replica_id` can be replaced: it is a member its node
/// reports as damaged, and the replicas that stay have a leader. Returns
/// the node of the replica. Nothing is taken from Group 0 and nothing
/// changes: a console checks a replacement this way before it submits it.
///
/// # Errors
/// As [`replace_damaged_replica`].
pub async fn check_replace_damaged_replica(
    ctx: &MembershipContext,
    store_id: u64,
    group_id: u64,
    replica_id: u64,
) -> Result<u64> {
    replaceable(ctx, store_id, group_id, replica_id)
        .await
        .map(|(node_id, _)| node_id)
}

/// Check that `replica_id` can be replaced and take the id of its
/// replacement from Group 0. Nothing of the group has changed yet.
///
/// # Errors
/// As [`replace_damaged_replica`].
pub async fn plan_replace_damaged_replica(
    ctx: &MembershipContext,
    store_id: u64,
    group_id: u64,
    replica_id: u64,
) -> Result<PlannedReplacement> {
    let (node_id, replicas) = replaceable(ctx, store_id, group_id, replica_id).await?;
    // Above every member's id, the damaged one's included.
    let used = replicas
        .iter()
        .map(|replica| replica.replica_id)
        .max()
        .unwrap_or(replica_id);
    let floor = used.checked_add(1).ok_or_else(|| Error::Validation {
        field: "replica_id".into(),
        message: "replica identity space is exhausted".into(),
    })?;
    let new_rid = ctx
        .membership()
        .allocate_replica_id(store_id, group_id, floor)
        .await
        .map_err(Error::from)?;
    Ok(PlannedReplacement {
        store_id,
        group_id,
        replaced_id: replica_id,
        node_id,
        replica_id: new_rid,
    })
}

/// Carry out a planned replacement: remove the damaged replica from the
/// group, then add its replacement on the same node. Returns the new id.
///
/// # Errors
/// As [`replace_damaged_replica`]. When the addition fails the group is
/// left without the damaged replica.
pub async fn run_replace_damaged_replica(
    ctx: &MembershipContext,
    plan: &PlannedReplacement,
    progress: ChangeProgress<'_>,
) -> Result<u64> {
    let (store_id, group_id, node_id) = (plan.store_id, plan.group_id, plan.node_id);
    let replica_id = plan.replaced_id;
    remove_member(
        ctx,
        store_id,
        group_id,
        replica_id,
        RemovedReplica::DamagedKeep,
        progress,
    )
    .await?;
    let added = async {
        let addition = plan_addition(ctx, store_id, group_id, node_id, Some(plan.replica_id)).await?;
        run_add_replica(ctx, &addition, progress).await
    };
    added.await.map_err(|error| {
        Error::Config(format!(
            "replica {replica_id} was removed from group {store_id}/{group_id}, but adding its \
             replacement on node {node_id} failed: {error}. Add a replica to the node to finish."
        ))
    })
}

/// What the first step of a replacement leaves: the node that still holds
/// the damaged replica. The replica that replaces it gets its id from
/// Group 0 when it is added, above the id of the one that was lost.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DetachedDamagedReplica {
    pub node_id: u64,
}

/// First step of [`replace_damaged_replica`]: remove the damaged replica
/// from the group. Its node is left as it is and goes on reporting the
/// replica as damaged until a replica is added to it.
///
/// # Errors
/// As [`replace_damaged_replica`]; nothing is changed when it fails before
/// the removal.
pub async fn detach_damaged_replica(
    ctx: &MembershipContext,
    store_id: u64,
    group_id: u64,
    replica_id: u64,
) -> Result<DetachedDamagedReplica> {
    let (node_id, _) = replaceable(ctx, store_id, group_id, replica_id).await?;
    remove_member(
        ctx,
        store_id,
        group_id,
        replica_id,
        RemovedReplica::DamagedKeep,
        &no_progress,
    )
    .await?;
    Ok(DetachedDamagedReplica { node_id })
}

/// The checks of a replacement: the replica is a member its node reports
/// as damaged, and the replicas that stay have a leader. Returns its node
/// and the group's members.
async fn replaceable(
    ctx: &MembershipContext,
    store_id: u64,
    group_id: u64,
    replica_id: u64,
) -> Result<(u64, Vec<crowdb_protocol::common::ReplicaValue>)> {
    let replicas = ctx.sysmd().list_replicas_in_group(store_id, group_id).await?;
    let target = replicas
        .iter()
        .find(|r| r.replica_id == replica_id)
        .ok_or_else(|| Error::NotFound {
            kind: "replica".into(),
            id: replica_id.to_string(),
        })?;
    let node_id = target.node_id;
    if damaged_replica_on(ctx, node_id, store_id, group_id).await? != Some(replica_id) {
        return Err(Error::Validation {
            field: "replica_id".into(),
            message: format!("node {node_id} does not report replica {replica_id} as damaged"),
        });
    }
    let others: Vec<_> = replicas
        .iter()
        .filter(|replica| replica.replica_id != replica_id)
        .map(|replica| (replica.node_id, replica.replica_id))
        .collect();
    if others.is_empty() {
        return Err(Error::Validation {
            field: "replica_id".into(),
            message: "the group's only replica cannot be replaced: no other replica holds its data".into(),
        });
    }
    // The changes need a leader among the replicas that stay. Without one
    // nothing is touched and the group waits for an operator.
    let peers = group_wiring::resolve(ctx, store_id, &others).await?;
    replica_join::source(&peers, store_id, group_id).await?;
    Ok((node_id, replicas))
}

/// Record that the id of a replica that leaves its group is not given out
/// again. This is the first write to Group 0 after the replica stepped
/// down: when it led Group 0, the write waits for the election of the next
/// leader. Every group takes this path; Group 0 answers the others at once.
async fn retire_removed_replica_id(
    ctx: &MembershipContext,
    store_id: u64,
    group_id: u64,
    replica_id: u64,
    removing: Reporter<'_>,
) -> Result<()> {
    super::replica_join::after_step_down(removing, ctx.timing.step_down_election, || async {
        ctx.membership()
            .retire_replica_id(store_id, group_id, replica_id)
            .await
            .map_err(Error::from)
    })
    .await
}

async fn remove_member(
    ctx: &MembershipContext,
    store_id: u64,
    group_id: u64,
    replica_id: u64,
    removed: RemovedReplica,
    progress: ChangeProgress<'_>,
) -> Result<()> {
    let removing = Reporter::new(ChangeStep::Removing, progress);
    let replicas = ctx.sysmd().list_replicas_in_group(store_id, group_id).await?;
    let target = replicas
        .iter()
        .find(|r| r.replica_id == replica_id)
        .ok_or_else(|| Error::NotFound {
            kind: "replica".into(),
            id: replica_id.to_string(),
        })?;
    let target_node = target.node_id;
    // Removing the last replica leaves no valid Paxos membership: the
    // caller removes the group instead.
    if replicas.len() == 1 {
        return Err(Error::Validation {
            field: "replica_id".into(),
            message: "the last replica of a group is removed with its group".into(),
        });
    }
    if target.voting && replicas.iter().filter(|replica| replica.voting).count() <= 1 {
        return Err(Error::Validation {
            field: "replica_id".into(),
            message: "a group must retain a voting replica".into(),
        });
    }
    let requested_members = replicas
        .iter()
        .filter(|replica| replica.replica_id != replica_id)
        .map(|replica| GroupMember {
            replica_id: replica.replica_id,
            node_id: replica.node_id,
            endpoint: replica.endpoint.clone(),
            voting: replica.voting,
        })
        .collect::<Vec<_>>();
    // Without the replica's node the members that stay must be a majority
    // of the configuration it leaves: they elect the leader of the next
    // one, and one of them holds every value this one chose.
    if removed == RemovedReplica::Unreachable {
        let voters = replicas.iter().filter(|replica| replica.voting).count();
        let staying = voters - usize::from(target.voting);
        if staying <= voters / 2 {
            return Err(Error::Validation {
                field: "replica_id".into(),
                message: format!(
                    "replica {replica_id} cannot be removed without its node: the {staying} of {voters} \
                     voting members that stay are no majority"
                ),
            });
        }
    }
    // Step 0: verify the target is reachable and step it down if it is the
    // leader before publishing the successor membership. A failed request
    // must leave Group 0 membership unchanged. A damaged replica does not
    // run and leads nothing. A node that is not asked needs no client.
    let target_client = if removed == RemovedReplica::Unreachable {
        None
    } else {
        Some(server_client(ctx, target_node).await?)
    };
    // The members that stay are resolved before the change is recorded:
    // nothing is read from Group 0 while they install.
    let mut staying = Vec::new();
    for peer in replicas.iter().filter(|peer| peer.replica_id != replica_id) {
        staying.push((peer.replica_id, server_client(ctx, peer.node_id).await?));
    }
    if let (RemovedReplica::Running, Some(target_client)) = (removed, &target_client) {
        removing.say(&format!("waiting for replica {replica_id} to step down"));
        target_client
            .step_down(
                store_id,
                group_id,
                &StepDownRequest {
                    reason: format!("replica {replica_id} removal"),
                },
            )
            .await
            .map_err(|error| Error::UpstreamRpc {
                node_id: target_node.to_string(),
                status: format!("step down before replica removal: {error}"),
            })?;
    }

    retire_removed_replica_id(ctx, store_id, group_id, replica_id, removing).await?;
    let installing = begin_membership_change(
        ctx,
        store_id,
        group_id,
        &replicas,
        requested_members,
        &staying,
        removing,
    )
    .await?;
    complete_removal(
        ctx,
        &installing,
        &staying,
        target_client.as_ref(),
        (replica_id, removed),
        removing,
    )
    .await
}

/// Take `replica_id` out of its group without its node, which does not
/// answer: the node is sent no request. A change of the group that is
/// recorded as begun is completed first, without asking or waiting for
/// that node; then the replica is removed as the next change. What its
/// node holds of the group stays there and is deleted when the node
/// answers again. A replica that is no member any more is removed already.
///
/// # Errors
/// Returns [`Error::Validation`] when the members that stay are no
/// majority, and what a member that stays or Group 0 refuses. A member
/// that stays and does not answer fails the removal before it is recorded.
pub async fn remove_unreachable_replica(
    ctx: &MembershipContext,
    store_id: u64,
    group_id: u64,
    replica_id: u64,
    progress: ChangeProgress<'_>,
) -> Result<()> {
    // A change that is recorded is completed, then the removal is another.
    for _ in 0..3 {
        let recorded = ctx.membership().read(store_id, group_id).await?;
        if let Some(installing) = recorded.filter(|recorded| {
            matches!(
                recorded.record().installation,
                GroupMembershipState::Installing { .. }
            )
        }) {
            finish_without(ctx, &installing, replica_id, progress).await?;
            continue;
        }
        let replicas = ctx.sysmd().list_replicas_in_group(store_id, group_id).await?;
        if !replicas.iter().any(|replica| replica.replica_id == replica_id) {
            return Ok(());
        }
        return remove_member(
            ctx,
            store_id,
            group_id,
            replica_id,
            RemovedReplica::Unreachable,
            progress,
        )
        .await;
    }
    Err(Error::Conflict {
        kind: "logical membership installation".into(),
        id: format!("{store_id}/{group_id}"),
    })
}

/// Complete the change `installing` records without `absent`, a replica
/// whose node does not answer: it is neither asked to install nor waited
/// for. The other members of the new configuration install the epoch, the
/// records of the change are written, and its boundary is fixed from what
/// the members that installed report. That is allowed while the members of
/// the configuration before that did not install are no majority of it,
/// which [`replica_join::finish_change`] checks.
async fn finish_without(
    ctx: &MembershipContext,
    installing: &GroupMembershipSnapshot,
    absent: u64,
    progress: ChangeProgress<'_>,
) -> Result<()> {
    let record = installing.record();
    let (store_id, group_id) = (record.store_id, record.group_id);
    let change = change_of(record).ok_or_else(|| Error::Conflict {
        kind: "logical membership installation".into(),
        id: format!("{store_id}/{group_id}"),
    })?;
    let install = (record.epoch, record.boundary_slot);
    // The members of the new configuration that are asked, the replica a
    // change adds last: its own install is what makes it vote.
    let mut asked: Vec<&GroupMember> = record
        .members
        .iter()
        .filter(|member| member.replica_id != absent)
        .collect();
    asked.sort_by_key(|member| {
        (
            change.adds && member.replica_id == change.replica_id,
            member.replica_id,
        )
    });
    let mut clients = Vec::with_capacity(asked.len());
    for member in asked {
        clients.push((member.replica_id, server_client(ctx, member.node_id).await?));
    }
    let order: Vec<(u64, &ServerClient)> = clients.iter().map(|(id, client)| (*id, client)).collect();
    if change.adds {
        let report = Reporter::new(ChangeStep::Promoting, progress);
        let added = record
            .members
            .iter()
            .find(|member| member.replica_id == change.replica_id)
            .ok_or_else(|| Error::NotFound {
                kind: "replica".into(),
                id: change.replica_id.to_string(),
            })?;
        let voting = RemoteReplicaInfo {
            replica_id: added.replica_id,
            endpoint: added.endpoint.clone(),
            voting: true,
        };
        let voting = &voting;
        replica_join::install_on_each(install.0, &order, report, |client| async move {
            client
                .add_remote_replicas_at_epoch(
                    store_id,
                    group_id,
                    std::slice::from_ref(voting),
                    install.0,
                    install.1,
                )
                .await
        })
        .await?;
        replica_join::group_zero_write(
            "record the new replica",
            &clients,
            store_id,
            group_id,
            report,
            || record_replica(ctx, installing, added.replica_id, added.node_id),
        )
        .await?;
        return replica_join::finish_change(ctx, installing, &clients, report).await;
    }
    let report = Reporter::new(ChangeStep::Removing, progress);
    // The replica the change removes: asked to delete its group unless it
    // is the one that does not answer.
    let (target_client, removed) = if change.replica_id == absent {
        (None, RemovedReplica::Unreachable)
    } else {
        let damaged = damaged_replica_on(ctx, change.node_id, store_id, group_id)
            .await
            .is_ok_and(|damaged| damaged == Some(change.replica_id));
        let removed = if damaged {
            RemovedReplica::DamagedDiscard
        } else {
            RemovedReplica::Running
        };
        (Some(server_client(ctx, change.node_id).await?), removed)
    };
    complete_removal(
        ctx,
        installing,
        &clients,
        target_client.as_ref(),
        (change.replica_id, removed),
        report,
    )
    .await
}

/// The removal of `replica_id` that is recorded as `Installing` and not
/// completed: the record, and the member it takes out as the record of
/// the epoch before names it.
async fn recorded_removal(
    ctx: &MembershipContext,
    store_id: u64,
    group_id: u64,
    replica_id: u64,
) -> Result<Option<(GroupMembershipSnapshot, GroupMember)>> {
    let Some(recorded) = ctx.membership().read(store_id, group_id).await? else {
        return Ok(None);
    };
    let GroupMembershipState::Installing { previous_members } = &recorded.record().installation else {
        return Ok(None);
    };
    let removed = |member: &&GroupMember| member.replica_id == replica_id;
    if recorded.record().members.iter().any(|member| removed(&member)) {
        return Ok(None);
    }
    let target = previous_members.iter().find(removed).cloned();
    Ok(target.map(|target| (recorded, target)))
}

/// Take up a removal whose change is recorded as `Installing`: the replica
/// stepped down before the record was written, some of the members that
/// stay may have installed the epoch without it, and its node may have
/// deleted the group. The replica is not asked to step down again, and
/// nothing waits for a leader: the group has none while its members are in
/// two epochs. The installs are repeated, which a member that has
/// installed answers as done, and the records are written.
async fn resume_removal(
    ctx: &MembershipContext,
    installing: &GroupMembershipSnapshot,
    target: &GroupMember,
    progress: ChangeProgress<'_>,
) -> Result<()> {
    let record = installing.record();
    let (store_id, group_id) = (record.store_id, record.group_id);
    let target_client = server_client(ctx, target.node_id).await?;
    let mut staying = Vec::new();
    for member in &record.members {
        staying.push((member.replica_id, server_client(ctx, member.node_id).await?));
    }
    let damaged = damaged_replica_on(ctx, target.node_id, store_id, group_id)
        .await
        .is_ok_and(|damaged| damaged == Some(target.replica_id));
    let removed = if damaged {
        RemovedReplica::DamagedDiscard
    } else {
        RemovedReplica::Running
    };
    complete_removal(
        ctx,
        installing,
        &staying,
        Some(&target_client),
        (target.replica_id, removed),
        Reporter::new(ChangeStep::Removing, progress),
    )
    .await
}

/// Carry out a removal that is recorded as `installing`: the members that
/// stay install the epoch without the replica, its node deletes the group,
/// and the replica's record and the change's end are written to Group 0.
async fn complete_removal(
    ctx: &MembershipContext,
    installing: &GroupMembershipSnapshot,
    staying: &replica_join::MemberClients,
    target_client: Option<&ServerClient>,
    (replica_id, removed): (u64, RemovedReplica),
    removing: Reporter<'_>,
) -> Result<()> {
    let record = installing.record();
    let (store_id, group_id) = (record.store_id, record.group_id);
    install_removal(
        staying,
        target_client,
        (store_id, group_id, replica_id),
        (record.epoch, record.boundary_slot),
        removed,
        removing,
    )
    .await?;

    // The group that changed elects a leader now; when it is Group 0
    // itself, these writes are repeated until it has one.
    let removed_key = KvReplicaKey {
        store_id,
        group_id,
        replica_id,
    };
    replica_join::group_zero_write(
        "delete the removed replica's record",
        staying,
        store_id,
        group_id,
        removing,
        || publication::remove(ctx, removed_key),
    )
    .await?;
    replica_join::finish_change(ctx, installing, staying, removing).await?;
    Ok(())
}

/// Install the epoch without `replica_id` on the members that stay, then
/// have the target's node delete its group. Without a client of that node
/// it is not asked: its group stays where it is.
async fn install_removal(
    staying: &replica_join::MemberClients,
    target_client: Option<&ServerClient>,
    (store_id, group_id, replica_id): (u64, u64, u64),
    (expected_epoch, boundary): (u64, Option<u64>),
    removed: RemovedReplica,
    removing: Reporter<'_>,
) -> Result<()> {
    // Step 1: Deregister from every peer.
    let order: Vec<(u64, &ServerClient)> = staying.iter().map(|(id, client)| (*id, client)).collect();
    replica_join::install_on_each(expected_epoch, &order, removing, |client| async move {
        match client
            .remove_remote_replica_at_epoch(store_id, group_id, replica_id, expected_epoch, boundary)
            .await
        {
            Err(error) if !already_absent(&error) => Err(error),
            _ => Ok(()),
        }
    })
    .await?;

    // Step 2: Delete the local group on the target node. A damaged group
    // installed no epoch to fence the request with.
    let Some(target_client) = target_client else {
        return Ok(());
    };
    if removed != RemovedReplica::DamagedKeep {
        removing.say(&format!(
            "deleting group {group_id} of replica {replica_id} on its node"
        ));
    }
    let what = format!("the node of replica {replica_id} to delete group {group_id}");
    replica_join::installed(&what, removing, || async {
        let deleted = match removed {
            RemovedReplica::Running => {
                target_client
                    .remove_replica_at_epoch(store_id, group_id, replica_id, expected_epoch)
                    .await
            }
            RemovedReplica::DamagedDiscard => {
                target_client.remove_replica(store_id, group_id, replica_id).await
            }
            RemovedReplica::DamagedKeep | RemovedReplica::Unreachable => Ok(()),
        };
        match deleted {
            Err(error) if !already_absent(&error) => Err(error),
            _ => Ok(()),
        }
    })
    .await
}

/// A membership change that is recorded as begun and not completed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RecordedChange {
    /// The change adds the replica; otherwise it removes it.
    pub adds: bool,
    pub replica_id: u64,
    pub node_id: u64,
    /// The membership epoch the change installs.
    pub epoch: u64,
}

/// The change a membership record names as begun and not completed: the
/// one replica by which its members differ from those of the epoch before.
/// `None` for a record that is ready and for the record of a group that is
/// being created.
#[must_use]
pub fn change_of(record: &GroupMembership) -> Option<RecordedChange> {
    let GroupMembershipState::Installing { previous_members } = &record.installation else {
        return None;
    };
    let only_in = |members: &[GroupMember], others: &[GroupMember]| {
        let mut only = members
            .iter()
            .filter(|member| !others.iter().any(|other| other.replica_id == member.replica_id));
        (only.next().cloned(), only.next().is_some())
    };
    let change = |adds: bool, member: GroupMember| RecordedChange {
        adds,
        replica_id: member.replica_id,
        node_id: member.node_id,
        epoch: record.epoch,
    };
    match (
        only_in(&record.members, previous_members),
        only_in(previous_members, &record.members),
    ) {
        _ if previous_members.is_empty() => None,
        ((Some(added), false), (None, _)) => Some(change(true, added)),
        ((None, _), (Some(removed), false)) => Some(change(false, removed)),
        _ => None,
    }
}

/// The change the membership record of a group names as begun and not
/// completed.
///
/// # Errors
/// Returns the error of the Group 0 read.
pub async fn recorded_change(
    ctx: &MembershipContext,
    store_id: u64,
    group_id: u64,
) -> Result<Option<RecordedChange>> {
    let recorded = ctx.membership().read(store_id, group_id).await?;
    Ok(recorded.and_then(|recorded| change_of(recorded.record())))
}

/// Complete the change the membership record of a group names as begun
/// and not completed: its coordinator stopped, or another one is still at
/// it. The installs are repeated, which a member that has installed
/// answers as done, and the records that end the change are written; an
/// install whose node does not answer is repeated until it does. Returns
/// the change, or `None` when the record names none.
///
/// # Errors
/// Returns what a node or Group 0 refused. A change that another
/// coordinator completed meanwhile is no error.
pub async fn finish_recorded_change(
    ctx: &MembershipContext,
    store_id: u64,
    group_id: u64,
    progress: ChangeProgress<'_>,
) -> Result<Option<RecordedChange>> {
    let Some(change) = recorded_change(ctx, store_id, group_id).await? else {
        return Ok(None);
    };
    let mut delay = replica_join::POST_INSTALL_RETRY_FIRST;
    loop {
        let outcome = if change.adds {
            match plan_addition(ctx, store_id, group_id, change.node_id, None).await {
                Ok(plan) => run_add_replica(ctx, &plan, progress).await.map(|_| ()),
                Err(error) => Err(error),
            }
        } else {
            remove_replica_reporting(ctx, store_id, group_id, change.replica_id, progress).await
        };
        let Err(error) = outcome else { break };
        // A frozen member may lose its registration before the executor even
        // obtains a management client. The recorded epoch still owns the change.
        let missing =
            matches!(&error, Error::NotFound { kind, .. } if kind == super::context::LIVE_KV_SERVER);
        if missing {
            let step = if change.adds {
                ChangeStep::Promoting
            } else {
                ChangeStep::Removing
            };
            progress(step, &format!("waiting for registration: no answer ({error})"));
            tokio::time::sleep(delay).await;
            delay = (delay * 2).min(replica_join::POST_INSTALL_RETRY_MAX);
        }
        // A concurrent coordinator may already have completed or superseded this epoch.
        match recorded_change(ctx, store_id, group_id).await {
            Ok(now) if now != Some(change) => break,
            Ok(_) if missing => {}
            _ => return Err(error),
        }
    }
    Ok(Some(change))
}

/// Record the change to `requested` as `Installing`, once the members that
/// stay are ready for it. `staying` holds their clients.
async fn begin_membership_change(
    ctx: &MembershipContext,
    store_id: u64,
    group_id: u64,
    existing: &[crowdb_protocol::common::ReplicaValue],
    requested: Vec<GroupMember>,
    staying: &replica_join::MemberClients,
    report: Reporter<'_>,
) -> Result<GroupMembershipSnapshot> {
    let authority = ctx.membership();
    let mut requested = requested;
    for member in &mut requested {
        if member.endpoint.is_empty() {
            let known = existing
                .iter()
                .find(|replica| replica.replica_id == member.replica_id)
                .and_then(|replica| (!replica.endpoint.is_empty()).then_some(replica.endpoint.clone()));
            member.endpoint = match known {
                Some(endpoint) => endpoint,
                None => rpc_endpoint_for_store(ctx, member.node_id, store_id)
                    .await
                    .ok_or_else(|| Error::NodeUnreachable {
                        node_id: member.node_id.to_string(),
                        reason: "could not determine crowdb-rpc endpoint".into(),
                    })?,
            };
        }
    }
    let current = authority.read(store_id, group_id).await?;
    let current = if let Some(current) = current {
        current
    } else {
        let mut members = Vec::with_capacity(existing.len());
        for replica in existing {
            let endpoint = if replica.endpoint.is_empty() {
                rpc_endpoint_for_store(ctx, replica.node_id, store_id)
                    .await
                    .ok_or_else(|| Error::NodeUnreachable {
                        node_id: replica.node_id.to_string(),
                        reason: "could not determine crowdb-rpc endpoint".into(),
                    })?
            } else {
                replica.endpoint.clone()
            };
            members.push(GroupMember {
                replica_id: replica.replica_id,
                node_id: replica.node_id,
                endpoint,
                voting: replica.voting,
            });
        }
        let created = authority
            .create(store_id, group_id, members)
            .await
            .map_err(Error::from)?;
        authority.complete(&created, None).await.map_err(Error::from)?
    };
    let requested = canonical_members(requested).map_err(|reason| Error::Validation {
        field: "members".into(),
        message: reason,
    })?;
    if matches!(
        current.record().installation,
        GroupMembershipState::Installing { .. }
    ) {
        if current.record().members == requested {
            // A previous coordinator may have lost its reply after the
            // Group-0 CAS. Reuse the exact Installing successor so fan-out
            // can resume without creating another epoch.
            return Ok(current);
        }
        return Err(Error::Conflict {
            kind: "logical membership installation".into(),
            id: format!("{store_id}/{group_id}"),
        });
    }
    replica_join::ready_for_next_change(current.record(), staying, report).await?;
    report.say("recording the change in Group 0");
    authority
        .begin_change(store_id, group_id, current.record().epoch, requested)
        .await
        .map_err(Error::from)
}
