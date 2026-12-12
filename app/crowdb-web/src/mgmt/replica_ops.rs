// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! A7: Logical replica plane — writes are submitted to Group 0 as
//! membership operations, reads take the Group 0 membership with live
//! role/leader overlays.

use super::membership_operation::{self, by_this_console, Removal};
use crate::error::{err_409, err_502, map_config_err, ErrorBody};
use crate::expand::Recursive;
use crate::state::AppState;
use axum::extract::{Path, Query, State};
use axum::http::StatusCode;
use axum::Json;
use crowdb_console_shared::cluster::{NodeId, ReplicaView};
use crowdb_console_shared::ops::OpContext;
use crowdb_protocol::kv_membership::GroupOperationKind;
use serde::Deserialize;

/// `GET /api/stores/:s/groups/:g/replicas`. Unified replica list from
/// Group 0 with runtime state from the monitor cache.
///
/// # Errors
/// Returns `404` if the group is not found.
pub(crate) async fn http_list_replicas(
    State(state): State<AppState>,
    Path((sid, gid)): Path<(u64, u64)>,
    Recursive(_depth): Recursive,
) -> Result<Json<Vec<ReplicaView>>, (StatusCode, Json<ErrorBody>)> {
    let view = super::group_ops::group_view(&state, sid, gid).await?;
    Ok(Json(view.replicas))
}

/// `GET /api/stores/:s/groups/:g/replicas/:rid`. Single replica detail
/// (logical view) from Group 0 with runtime state overlay.
///
/// # Errors
/// Returns `404` if the group or replica is not found.
pub(crate) async fn http_get_replica(
    State(state): State<AppState>,
    Path((sid, gid, rid)): Path<(u64, u64, u64)>,
    Recursive(_depth): Recursive,
) -> Result<Json<ReplicaView>, (StatusCode, Json<ErrorBody>)> {
    let view = super::group_ops::group_view(&state, sid, gid).await?;
    let replica = view
        .replicas
        .iter()
        .find(|r| r.replica_id == rid)
        .ok_or_else(|| {
            (
                StatusCode::NOT_FOUND,
                Json(ErrorBody {
                    error: format!("replica {rid} not found in group {gid}"),
                }),
            )
        })?;
    Ok(Json(replica.clone()))
}

/// The replica's id is not part of the request: Group 0 gives it. A body
/// that names one is refused instead of being given another id.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct AddReplicaBody {
    pub node_id: NodeId,
}

/// `POST /api/stores/:s/groups/:g/replicas`. Add a replica to an
/// existing group. The request returns `202` once the addition has passed
/// its checks and is recorded in Group 0, whose leader carries it out; the
/// group view reports where it stands as `change`. The reply names the
/// operation and the node; the id of the new replica is taken when the
/// addition begins.
///
/// Group 0 records no operation for its own members: this console carries
/// its addition out in the background, and the reply names the replica.
///
/// # Errors
/// Returns `404` if the group doesn't exist, `409` if the node already
/// holds a replica of it or the group has a change in progress, and `502`
/// if Group 0 cannot be read. A failure after the checks is reported by
/// the group view's `change`.
pub(crate) async fn http_add_replica(
    State(state): State<AppState>,
    Path((sid, gid)): Path<(u64, u64)>,
    Json(body): Json<AddReplicaBody>,
) -> Result<(StatusCode, Json<serde_json::Value>), (StatusCode, Json<ErrorBody>)> {
    let ctx = state.op_context().await.map_err(|e| err_502(format!("{e}")))?;
    if !by_this_console(sid, gid) {
        return added(&ctx, (sid, gid), body.node_id)
            .await
            .map_err(map_config_err);
    }
    // Resolve existing replicas from group-0 sysdata for cache refresh
    // after the add. The ops function validates group existence.
    let existing_replicas: Vec<NodeId> = ctx
        .sysmd()
        .list_replicas_in_group(sid, gid)
        .await
        .map_err(|e| map_config_err(e.into()))?
        .iter()
        .map(|r| r.node_id)
        .collect();

    let refresh: Vec<NodeId> = existing_replicas
        .iter()
        .filter(|&&nid| nid != body.node_id)
        .copied()
        .collect();
    let change = super::membership_change::start_add(&state, ctx, (sid, gid), body.node_id, refresh)
        .await
        .map_err(map_config_err)?;
    Ok((
        StatusCode::ACCEPTED,
        Json(serde_json::json!({
            "store_id": sid,
            "group_id": gid,
            "replica_id": change.replica_id,
            "node_id": change.node_id,
        })),
    ))
}

type Accepted = (StatusCode, Json<serde_json::Value>);

/// Submit the addition of a replica on `node_id` and say what was recorded.
pub(crate) async fn added(
    ctx: &OpContext,
    (sid, gid): (u64, u64),
    node_id: NodeId,
) -> crowdb_console_shared::error::Result<Accepted> {
    let kind = GroupOperationKind::AddReplica { node_id };
    let submitted = membership_operation::submit(ctx, (sid, gid), kind).await?;
    Ok((
        StatusCode::ACCEPTED,
        Json(serde_json::json!({
            "store_id": sid,
            "group_id": gid,
            "operation_id": submitted.id,
            "node_id": node_id,
        })),
    ))
}

/// Submit the replacement of the damaged replica `rid` and say what was
/// recorded.
pub(crate) async fn replaced(
    ctx: &OpContext,
    (sid, gid): (u64, u64),
    rid: u64,
) -> crowdb_console_shared::error::Result<Accepted> {
    let replicas = ctx.sysmd().list_replicas_in_group(sid, gid).await?;
    let node_id = replicas
        .iter()
        .find(|replica| replica.replica_id == rid)
        .map_or(0, |replica| replica.node_id);
    let kind = GroupOperationKind::ReplaceReplica { replica_id: rid };
    let submitted = membership_operation::submit(ctx, (sid, gid), kind).await?;
    Ok((
        StatusCode::ACCEPTED,
        Json(serde_json::json!({
            "store_id": sid,
            "group_id": gid,
            "operation_id": submitted.id,
            "replaced_replica_id": rid,
            "node_id": node_id,
        })),
    ))
}

/// How a replica is removed: `?unreachable=true` takes a member out of
/// its group without its node, which does not answer.
#[derive(Debug, Default, Deserialize)]
pub(crate) struct RemoveReplicaQuery {
    #[serde(default)]
    pub unreachable: bool,
}

/// Submit the removal of replica `rid` and wait for it up to
/// [`REMOVAL_WAIT`]: `204` when the replica is removed in that time, `202`
/// when the operation goes on, `409` with its reason when it came to rest
/// without removing the replica. With `unreachable` the member is taken
/// out without its node.
pub(crate) async fn removed(
    ctx: &OpContext,
    (sid, gid): (u64, u64),
    (rid, unreachable): (u64, bool),
) -> Result<StatusCode, (StatusCode, Json<ErrorBody>)> {
    let removal = membership_operation::remove(ctx, (sid, gid), (rid, unreachable), REMOVAL_WAIT)
        .await
        .map_err(map_config_err)?;
    match removal {
        Removal::Done => Ok(StatusCode::NO_CONTENT),
        Removal::Going(_) => Ok(StatusCode::ACCEPTED),
        Removal::Rested(operation) => Err(err_409(membership_operation::rested(&operation))),
    }
}

/// `DELETE /api/stores/:s/groups/:g/replicas/:rid`. Remove a replica. The
/// removal is recorded in Group 0, whose leader carries it out; the request
/// waits for it up to [`REMOVAL_WAIT`]. Returns `204` when the removal
/// ended in that time and `202` when it goes on: the group view reports
/// where it stands as `change`. Removing the last replica of a group
/// deletes the group.
///
/// With `?unreachable=true` the member is taken out without its node,
/// which does not answer: the node is sent no request, and what it holds
/// of the group is deleted when it answers again. Such a removal takes the
/// place of an operation whose change is recorded and waits for a node.
///
/// Group 0 records no operation for its own members: this console carries
/// its removal out, with the same wait.
///
/// # Errors
/// Returns `404` if the group or replica is not found and `409` if the
/// group has a change in progress, or the removal came to rest without
/// removing the replica.
pub(crate) async fn http_remove_replica(
    State(state): State<AppState>,
    Path((sid, gid, rid)): Path<(u64, u64, u64)>,
    Query(query): Query<RemoveReplicaQuery>,
) -> Result<StatusCode, (StatusCode, Json<ErrorBody>)> {
    if query.unreachable && by_this_console(sid, gid) {
        return Err(err_409(GROUP_ZERO_NEEDS_ITS_NODES));
    }
    let ctx = state.op_context().await.map_err(|e| err_502(format!("{e}")))?;
    // Resolve the target + peers from group-0 sysdata before removal
    // so we can refresh their caches afterwards. The ops function
    // validates group/replica existence.
    let replicas = ctx
        .sysmd()
        .list_replicas_in_group(sid, gid)
        .await
        .map_err(|e| map_config_err(e.into()))?;
    let target_node = replicas.iter().find(|r| r.replica_id == rid).map(|r| r.node_id);
    let peers: Vec<NodeId> = replicas
        .iter()
        .filter(|r| r.replica_id != rid)
        .map(|r| r.node_id)
        .collect();

    let mut refresh_targets: Vec<NodeId> = peers.clone();
    if let Some(target) = target_node {
        refresh_targets.push(target);
    }
    if !by_this_console(sid, gid) {
        let status = removed(&ctx, (sid, gid), (rid, query.unreachable)).await?;
        futures::future::join_all(
            refresh_targets
                .iter()
                .map(|node_id| super::refresh_node_cache(&state, *node_id)),
        )
        .await;
        return Ok(status);
    }
    let ended = super::membership_change::remove(
        &state,
        ctx,
        (sid, gid),
        (rid, target_node.unwrap_or(0)),
        refresh_targets,
        REMOVAL_WAIT,
    )
    .await
    .map_err(map_config_err)?;
    Ok(if ended {
        StatusCode::NO_CONTENT
    } else {
        StatusCode::ACCEPTED
    })
}

/// Group 0 records no operation for itself, and the console that changes
/// its members asks every node.
pub(crate) const GROUP_ZERO_NEEDS_ITS_NODES: &str =
    "a member of Group 0 is not removed without its node: Group 0 changes its own members by hand";

/// How long a request that removes a replica waits for the removal. One
/// that takes longer waits for a member that does not answer: it goes on
/// and the request returns `202`.
pub(crate) const REMOVAL_WAIT: std::time::Duration = std::time::Duration::from_secs(30);

/// `POST /api/stores/:s/groups/:g/replicas/:rid/replace`. Replace a replica
/// whose journal its node found damaged: remove it from the group and add a
/// new replica under another id on the same node. The request returns
/// `202` once the replacement has passed its checks and is recorded in
/// Group 0, whose leader carries both steps out; the group view reports
/// where they stand as `change`.
///
/// Group 0 records no operation for its own members: this console carries
/// its replacement out in the background.
///
/// # Errors
/// Returns `404` if the replica is not found, `400` if its node does not
/// report it damaged and `409` when the group has a change in progress. A
/// failure after the checks is reported by the group view's `change`; its
/// message says whether the replica was already removed when the failure
/// happened.
pub(crate) async fn http_replace_replica(
    State(state): State<AppState>,
    Path((sid, gid, rid)): Path<(u64, u64, u64)>,
) -> Result<(StatusCode, Json<serde_json::Value>), (StatusCode, Json<ErrorBody>)> {
    let ctx = state.op_context().await.map_err(|e| err_502(format!("{e}")))?;
    if !by_this_console(sid, gid) {
        return replaced(&ctx, (sid, gid), rid).await.map_err(map_config_err);
    }
    let replicas = ctx
        .sysmd()
        .list_replicas_in_group(sid, gid)
        .await
        .map_err(|e| map_config_err(e.into()))?;
    let refresh_targets: Vec<NodeId> = replicas.iter().map(|r| r.node_id).collect();

    let change = super::membership_change::start_replace(&state, ctx, (sid, gid), rid, refresh_targets)
        .await
        .map_err(map_config_err)?;
    Ok((
        StatusCode::ACCEPTED,
        Json(serde_json::json!({
            "store_id": sid,
            "group_id": gid,
            "replaced_replica_id": rid,
            "replica_id": change.replica_id,
            "node_id": change.node_id,
        })),
    ))
}

/// `POST /api/stores/:s/groups/:g/change/cancel`. Ask for the membership
/// operation the group has in progress to be cancelled: its executor rolls
/// it back when it sees the request. Returns `204` once the request is
/// recorded; the group view reports how the operation ended.
///
/// # Errors
/// Returns `409` with the reason when the group has no operation in
/// progress, or its change is recorded already and can only be completed.
pub(crate) async fn http_cancel_change(
    State(state): State<AppState>,
    Path((sid, gid)): Path<(u64, u64)>,
) -> Result<StatusCode, (StatusCode, Json<ErrorBody>)> {
    let ctx = state.op_context().await.map_err(|e| err_502(format!("{e}")))?;
    membership_operation::cancel(&ctx, sid, gid)
        .await
        .map_err(map_config_err)?;
    Ok(StatusCode::NO_CONTENT)
}

/// `POST /api/stores/:s/groups/:g/change/retry`. Have the stopped
/// membership operation of the group tried again. Returns `204` once it
/// is recorded as submitted again.
///
/// # Errors
/// Returns `409` with the reason when the group has no stopped operation.
pub(crate) async fn http_retry_change(
    State(state): State<AppState>,
    Path((sid, gid)): Path<(u64, u64)>,
) -> Result<StatusCode, (StatusCode, Json<ErrorBody>)> {
    let ctx = state.op_context().await.map_err(|e| err_502(format!("{e}")))?;
    membership_operation::retry(&ctx, sid, gid)
        .await
        .map_err(map_config_err)?;
    Ok(StatusCode::NO_CONTENT)
}
