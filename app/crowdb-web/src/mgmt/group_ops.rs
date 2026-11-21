// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! A6: Logical group plane — writes delegate to `ops::kv_logical`,
//! reads Group 0 topology with live role/leader overlays.

use crate::error::{err_502, map_config_err, ErrorBody};
use crate::expand::Recursive;
use crate::mgmt::{cluster_initialized, refresh_node_cache};
use crate::state::AppState;
use axum::extract::{Path, State};
use axum::http::StatusCode;
use axum::Json;
use crowdb_console_shared::clients::http::ServerClient;
use crowdb_console_shared::cluster::{
    GroupHealth, GroupSummary, GroupView, NodeGroup, NodeId, ReplicaDamage, ReplicaRole, ReplicaState,
    ReplicaView,
};
use crowdb_console_shared::monitor::legacy_topology_to_node_stores;
use crowdb_console_shared::ops;
use crowdb_protocol::common::ReplicaValue;
use crowdb_protocol::kv_membership::GroupMembershipState;
use serde::Deserialize;
use std::collections::HashMap;

/// `GET /api/stores/:store_id/groups`. List Group 0 groups.
///
/// # Errors
/// Returns `404` if the store is not found, or `502` if Group 0 is unavailable.
pub(crate) async fn http_list_groups(
    State(state): State<AppState>,
    Path(sid): Path<u64>,
    Recursive(_depth): Recursive,
) -> Result<Json<Vec<GroupSummary>>, (StatusCode, Json<ErrorBody>)> {
    let view = super::store_ops::store_view(&state, sid).await?;
    Ok(Json(view.groups))
}

#[derive(Debug, Deserialize)]
pub(crate) struct FreeIdsQuery {
    pub store: Option<u64>,
}

/// `GET /api/kv/free-ids[?store=<id>]`. The ids the dialogs offer for a
/// new store and, with `store`, for a new group of it and its first
/// replica. They are computed from what refuses a creation, Group 0 and
/// the nodes, so that the default can be accepted as it is.
///
/// # Errors
/// Returns `502` if Group 0 cannot be read.
pub(crate) async fn http_free_ids(
    State(state): State<AppState>,
    axum::extract::Query(query): axum::extract::Query<FreeIdsQuery>,
) -> Result<Json<ops::kv_logical::FreeIds>, (StatusCode, Json<ErrorBody>)> {
    let ctx = state
        .op_context()
        .await
        .map_err(|error| err_502(error.to_string()))?;
    ops::kv_logical::free_ids(&ctx, query.store)
        .await
        .map(Json)
        .map_err(|error| err_502(error.to_string()))
}

#[derive(Debug, Deserialize)]
pub(crate) struct CreateGroupBody {
    pub group_id: u64,
    pub replica_id: u64,
    pub nodes: Vec<NodeId>,
}

/// `POST /api/stores/:store_id/groups`. Create a group across the listed
/// nodes. Delegates to `ops::kv_logical::add_group` which handles
/// local group creation, remote wiring, sysdata recording, and rollback.
///
/// # Errors
/// Returns `409` if the cluster is not initialized (non-zero store),
/// `502` if any upstream RPC fails, `500` if config persistence fails.
pub(crate) async fn http_add_group(
    State(state): State<AppState>,
    Path(sid): Path<u64>,
    Json(body): Json<CreateGroupBody>,
) -> Result<(StatusCode, Json<serde_json::Value>), (StatusCode, Json<ErrorBody>)> {
    if sid != 0 && !cluster_initialized(&state).await {
        return Err((
            StatusCode::CONFLICT,
            Json(ErrorBody {
                error: "cluster not initialized; call POST /api/cluster/init first".into(),
            }),
        ));
    }
    // Ensure the group-0 leader is available before the sysdata write
    // inside add_group. Right after a resetAll + cluster init, the
    // election may still be in progress and op_context would seed a
    // stale/non-leader endpoint, causing a 5s retry cycle.
    if sid != 0 {
        state.refresh_group0_leader(None).await;
    }
    let ctx = state.op_context().await.map_err(|e| err_502(format!("{e}")))?;
    ops::kv_logical::add_group(&ctx, sid, body.group_id, body.replica_id, &body.nodes)
        .await
        .map_err(map_config_err)?;

    // Refresh the monitor cache for all target nodes so health badges
    // and RPC endpoint resolution reflect the new group.
    futures::future::join_all(body.nodes.iter().map(|&nid| refresh_node_cache(&state, nid))).await;

    Ok((
        StatusCode::CREATED,
        Json(serde_json::json!({
            "store_id": sid,
            "group_id": body.group_id,
            "nodes": body.nodes,
        })),
    ))
}

/// `GET /api/stores/:store_id/groups/:group_id`. Group 0 membership with
/// observed per-replica runtime state.
///
/// # Errors
/// Returns `404` if the group is not found, or `502` if Group 0 is unavailable.
pub(crate) async fn http_get_group(
    State(state): State<AppState>,
    Path((sid, gid)): Path<(u64, u64)>,
    Recursive(_depth): Recursive,
) -> Result<Json<GroupView>, (StatusCode, Json<ErrorBody>)> {
    group_view(&state, sid, gid).await.map(Json)
}

pub(super) async fn group_view(
    state: &AppState,
    sid: u64,
    gid: u64,
) -> Result<GroupView, (StatusCode, Json<ErrorBody>)> {
    let ctx = state
        .op_context()
        .await
        .map_err(|error| err_502(error.to_string()))?;
    let group = ctx
        .sysmd()
        .get_group(sid, gid)
        .await
        .map_err(|error| err_502(format!("Group 0 group lookup failed: {error}")))?;
    if group.is_none() {
        return Err((
            StatusCode::NOT_FOUND,
            Json(ErrorBody {
                error: format!("group {gid} in store {sid} not found"),
            }),
        ));
    }
    let mut members = ctx
        .sysmd()
        .list_replicas_in_group(sid, gid)
        .await
        .map_err(|error| err_502(format!("Group 0 replica lookup failed: {error}")))?;
    let membership = ctx
        .membership()
        .read(sid, gid)
        .await
        .map_err(|error| err_502(format!("Group 0 membership authority lookup failed: {error}")))?;
    // A change that is recorded as begun names its members before the
    // record of a replica it adds is written. That replica is shown as a
    // member: when its node does not answer, it is the one to remove.
    if let Some(recorded) = membership
        .as_ref()
        .map(crowdb_paxos_kv_client::GroupMembershipSnapshot::record)
    {
        if matches!(recorded.installation, GroupMembershipState::Installing { .. }) {
            for member in &recorded.members {
                if !members.iter().any(|known| known.replica_id == member.replica_id) {
                    members.push(ReplicaValue {
                        store_id: sid,
                        group_id: gid,
                        replica_id: member.replica_id,
                        node_id: member.node_id,
                        role: String::new(),
                        voting: member.voting,
                        endpoint: member.endpoint.clone(),
                    });
                }
            }
        }
    }
    let instances = ctx
        .sysmd()
        .read_all_kv_server_instances()
        .await
        .map_err(|error| err_502(format!("Group 0 service lookup failed: {error}")))?;
    let mut registered = HashMap::<NodeId, Vec<String>>::new();
    for (_, instance) in instances {
        if let Some(node_id) = instance
            .extra
            .as_ref()
            .and_then(|extra| extra.kv_server.as_ref())
            .and_then(|extra| extra.node_id)
        {
            registered.entry(node_id).or_default().push(instance.rpc_endpoint);
        }
    }
    let topologies = member_topologies(&members, &registered).await;
    // A replica that is joining is no member yet: the members hold it as a
    // non-voting remote. Its node is asked only when there is one.
    let joining = joining_ids(sid, gid, &members, &topologies);
    let others = if joining.is_empty() {
        Vec::new()
    } else {
        other_topologies(&members, &registered).await
    };
    let joining = joining_replicas(sid, gid, &joining, &others);
    let reports = members
        .iter()
        .zip(&topologies)
        .map(|(member, stores)| {
            stores.as_ref().map_or(Observed::Absent, |stores| {
                observed_replica(member, sid, gid, stores)
            })
        })
        .collect();
    let member_nodes: Vec<(u64, NodeId)> = members
        .iter()
        .map(|member| (member.replica_id, member.node_id))
        .collect();
    let mut view = project_group(sid, gid, members, reports, joining, membership.as_ref());
    if super::membership_operation::by_this_console(sid, gid) {
        // A change of Group 0 that its record names as begun and nobody
        // completes is taken up.
        let recorded = membership
            .as_ref()
            .and_then(|membership| crowdb_console_shared::ops::kv_logical::change_of(membership.record()));
        super::membership_change::observe(state, (sid, gid), recorded);
        view.change = super::membership_change::of(state, sid, gid);
    } else {
        view.change = super::membership_operation::change(&ctx, sid, gid, &member_nodes)
            .await
            .map_err(|error| err_502(format!("Group 0 membership operation lookup failed: {error}")))?;
    }
    Ok(view)
}

/// A replica that is joining the group: a member holds it as a non-voting
/// remote and no membership record names it.
struct Joining {
    replica_id: u64,
    /// `0` when no node that answers reports the replica.
    node_id: NodeId,
    applied: Option<u64>,
}

type Topology = Vec<crowdb_console_shared::snapshot::StoreView>;

/// The ids the members hold as non-voting remotes of the group and that
/// are not members.
fn joining_ids(sid: u64, gid: u64, members: &[ReplicaValue], topologies: &[Option<Topology>]) -> Vec<u64> {
    let mut ids: Vec<u64> = topologies
        .iter()
        .flatten()
        .flatten()
        .filter(|store| store.store_id == sid)
        .flat_map(|store| &store.groups)
        .filter(|group| group.group_id == gid)
        .flat_map(|group| &group.remotes)
        .filter(|remote| !remote.voting)
        .map(|remote| remote.id)
        .filter(|id| !members.iter().any(|member| member.replica_id == *id))
        .collect();
    ids.sort_unstable();
    ids.dedup();
    ids
}

/// Where each joining replica runs and what it has applied, from the
/// topologies of the nodes that hold no member.
fn joining_replicas(sid: u64, gid: u64, ids: &[u64], others: &[(NodeId, Topology)]) -> Vec<Joining> {
    ids.iter()
        .map(|id| {
            let hosted = others.iter().find_map(|(node_id, stores)| {
                stores
                    .iter()
                    .filter(|store| store.store_id == sid)
                    .flat_map(|store| &store.groups)
                    .find(|group| {
                        group.group_id == gid && group.local_replica_id == *id && !group.local_replica.voting
                    })
                    .map(|group| {
                        let applied = group.read_state.as_ref().map(|state| state.contiguous_applied);
                        (*node_id, applied)
                    })
            });
            Joining {
                replica_id: *id,
                node_id: hosted.map_or(0, |(node_id, _)| node_id),
                applied: hosted.and_then(|(_, applied)| applied),
            }
        })
        .collect()
}

async fn topology_of(registered: &HashMap<NodeId, Vec<String>>, node_id: NodeId) -> Option<Topology> {
    let endpoint = registered
        .get(&node_id)
        .filter(|endpoints| endpoints.len() == 1)?;
    ServerClient::new(&endpoint[0]).ok()?.topology().await.ok()
}

/// What each member's node reports, `None` for a node that does not answer.
async fn member_topologies(
    members: &[ReplicaValue],
    registered: &HashMap<NodeId, Vec<String>>,
) -> Vec<Option<Topology>> {
    futures::future::join_all(
        members
            .iter()
            .map(|member| topology_of(registered, member.node_id)),
    )
    .await
}

/// What the registered nodes that hold no member report.
async fn other_topologies(
    members: &[ReplicaValue],
    registered: &HashMap<NodeId, Vec<String>>,
) -> Vec<(NodeId, Topology)> {
    let nodes = registered
        .keys()
        .copied()
        .filter(|node_id| !members.iter().any(|member| member.node_id == *node_id));
    futures::future::join_all(nodes.map(|node_id| async move {
        topology_of(registered, node_id)
            .await
            .map(|stores| (node_id, stores))
    }))
    .await
    .into_iter()
    .flatten()
    .collect()
}

/// What a member's node reports about its replica of the group.
enum Observed {
    Running(Box<NodeGroup>),
    /// The node holds the replica and does not run it: its journal is damaged.
    Damaged(ReplicaDamage),
    Absent,
}

fn observed_replica(
    member: &ReplicaValue,
    sid: u64,
    gid: u64,
    stores: &[crowdb_console_shared::snapshot::StoreView],
) -> Observed {
    let damaged = stores
        .iter()
        .filter(|store| store.store_id == sid)
        .flat_map(|store| &store.damaged_groups)
        .find(|damaged| damaged.group_id == gid && damaged.replica_id == member.replica_id);
    if let Some(damaged) = damaged {
        return Observed::Damaged(ReplicaDamage {
            reason: damaged.reason.clone(),
            detected_unix_ms: damaged.detected_unix_ms,
        });
    }
    legacy_topology_to_node_stores(member.node_id, stores)
        .get(&sid)
        .and_then(|store| {
            store
                .groups
                .iter()
                .find(|group| group.group_id == gid && group.local.replica_id == member.replica_id)
                .cloned()
        })
        .map_or(Observed::Absent, |group| Observed::Running(Box::new(group)))
}

/// The group view of `members`, each with the topology its node reports,
/// `None` for a node that does not answer.
#[cfg(feature = "test-util")]
#[must_use]
pub fn project_group_for_tests(
    sid: u64,
    gid: u64,
    members: Vec<ReplicaValue>,
    topologies: &[Option<Vec<crowdb_console_shared::snapshot::StoreView>>],
) -> GroupView {
    project_group_with_others_for_tests(sid, gid, members, topologies, &[])
}

/// As [`project_group_for_tests`], with the topologies of nodes that hold
/// no member: a replica that is joining runs on one of them.
#[cfg(feature = "test-util")]
#[must_use]
pub fn project_group_with_others_for_tests(
    sid: u64,
    gid: u64,
    members: Vec<ReplicaValue>,
    topologies: &[Option<Vec<crowdb_console_shared::snapshot::StoreView>>],
    others: &[(NodeId, Vec<crowdb_console_shared::snapshot::StoreView>)],
) -> GroupView {
    let joining = joining_ids(sid, gid, &members, topologies);
    let joining = joining_replicas(sid, gid, &joining, others);
    let reports = members
        .iter()
        .zip(topologies)
        .map(|(member, stores)| {
            stores.as_ref().map_or(Observed::Absent, |stores| {
                observed_replica(member, sid, gid, stores)
            })
        })
        .collect();
    project_group(sid, gid, members, reports, joining, None)
}

fn project_group(
    sid: u64,
    gid: u64,
    members: Vec<ReplicaValue>,
    reports: Vec<Observed>,
    joining: Vec<Joining>,
    membership: Option<&crowdb_paxos_kv_client::GroupMembershipSnapshot>,
) -> GroupView {
    let mut replicas = Vec::with_capacity(members.len());
    let mut observed = 0usize;
    let mut read_state = None;
    let mut has_leader = false;
    for (member, report) in members.into_iter().zip(reports) {
        let unobserved = |state, damage| ReplicaView {
            replica_id: member.replica_id,
            node_id: member.node_id,
            role: ReplicaRole::Unknown,
            state,
            engine_healthy: false,
            crowtree_stats: None,
            election: None,
            damage,
            applied: None,
            catch_up_target: None,
        };
        let replica = match report {
            Observed::Running(local) => {
                observed += 1;
                if local.local.role == ReplicaRole::Leader {
                    has_leader = true;
                    read_state = local.read_state;
                }
                ReplicaView {
                    replica_id: member.replica_id,
                    node_id: member.node_id,
                    role: local.local.role,
                    state: local.local.state,
                    engine_healthy: local.local.engine_healthy,
                    crowtree_stats: local.local.crowtree_stats,
                    election: local.local.election,
                    damage: None,
                    applied: None,
                    catch_up_target: None,
                }
            }
            // A damaged replica does not run: it is not an observed member.
            Observed::Damaged(damage) => unobserved(ReplicaState::Damaged, Some(damage)),
            Observed::Absent => unobserved(ReplicaState::Unknown, None),
        };
        replicas.push(replica);
    }
    let total = replicas.len();
    let state = if observed == 0 {
        GroupHealth::Unknown
    } else if !has_leader || observed < total / 2 + 1 {
        GroupHealth::Unavailable
    } else if observed == total {
        GroupHealth::Healthy
    } else {
        GroupHealth::Degraded
    };
    // A joining replica is shown with the members and counts in nothing:
    // it is no member and does not vote.
    let target = read_state.as_ref().map(|state| state.contiguous_applied);
    replicas.extend(joining.into_iter().map(|joining| ReplicaView {
        replica_id: joining.replica_id,
        node_id: joining.node_id,
        role: ReplicaRole::Unknown,
        state: ReplicaState::CatchingUp,
        engine_healthy: joining.applied.is_some(),
        crowtree_stats: None,
        election: None,
        damage: None,
        applied: joining.applied,
        catch_up_target: target,
    }));
    GroupView {
        store_id: sid,
        group_id: gid,
        replicas,
        state,
        read_state,
        membership_epoch: membership.as_ref().map(|value| value.record().epoch),
        membership_state: membership
            .as_ref()
            .map(|value| match &value.record().installation {
                crowdb_protocol::kv_membership::GroupMembershipState::Installing { .. } => {
                    "installing".to_string()
                }
                crowdb_protocol::kv_membership::GroupMembershipState::Ready => "ready".to_string(),
            }),
        change: None,
    }
}

/// `DELETE /api/stores/:store_id/groups/:group_id`. Delete the group
/// across every hosting node. Delegates to `ops::kv_logical::remove_group`
/// which handles fan-out + sysdata cleanup + config update.
///
/// # Errors
/// Returns `409` if removing group 0 in store 0,
/// `500` if config persistence fails.
pub(crate) async fn http_remove_group(
    State(state): State<AppState>,
    Path((sid, gid)): Path<(u64, u64)>,
) -> Result<StatusCode, (StatusCode, Json<ErrorBody>)> {
    if sid == 0 && gid == 0 {
        return Err((
            StatusCode::CONFLICT,
            Json(ErrorBody {
                error:
                    "group 0 in store 0 is the system group; destroy and recreate the cluster to remove it"
                        .into(),
            }),
        ));
    }
    let ctx = state.op_context().await.map_err(|e| err_502(format!("{e}")))?;
    // Resolve hosting nodes from group-0 sysdata before removal
    // so we can refresh their caches afterwards.
    let hosting_nodes: Vec<NodeId> = ctx
        .sysmd()
        .list_replicas_in_group(sid, gid)
        .await
        .map_err(|e| map_config_err(e.into()))?
        .iter()
        .map(|r| r.node_id)
        .collect();
    ops::kv_logical::remove_group(&ctx, sid, gid)
        .await
        .map_err(map_config_err)?;

    futures::future::join_all(hosting_nodes.iter().map(|&nid| refresh_node_cache(&state, nid))).await;
    Ok(StatusCode::NO_CONTENT)
}
