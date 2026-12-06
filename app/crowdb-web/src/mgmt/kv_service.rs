// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! Deleting the KV server of a node. The node's replicas leave their groups
//! first: a KV server that still holds a member is not stopped for good.

use axum::extract::{Path, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::Json;
use crowdb_console_shared::ops::OpContext;
use crowdb_protocol::common::ReplicaValue;
use crowdb_protocol::mgmt::node::NodeServiceAction;
use serde_json::json;

use super::membership_operation::{self, by_this_console, Removal};
use super::replica_ops::REMOVAL_WAIT;
use crate::error::{err_409, err_502, map_config_err, ErrorBody};
use crate::state::AppState;

type Failure = (StatusCode, Json<ErrorBody>);

/// `DELETE /api/nodes/:node_id/server`. Delete the KV server of a node.
///
/// The node's replica of every group is deleted first: each removal is
/// recorded in Group 0, whose leader carries it out, and the request waits
/// for them up to [`REMOVAL_WAIT`]. A replica is deleted, not moved: its
/// group has one member fewer. With no replica left on the node, its monitor
/// is asked to delete the KV server. Returns `204` then. Returns `202` with
/// the groups that still lose their replica when the removals go on: the KV
/// server stays, and the request is repeated once they ended.
///
/// # Errors
/// Returns `409` and changes nothing when the node holds a replica of Group 0,
/// whose members change by hand, or when a group would have more members out
/// than it tolerates. Returns `409` when a group has another change in
/// progress or a removal came to rest without removing the replica; the
/// removals already recorded go on.
pub(crate) async fn http_delete_node_server(
    State(state): State<AppState>,
    Path(node_id): Path<u64>,
) -> Result<Response, Failure> {
    let ctx = state
        .op_context()
        .await
        .map_err(|error| err_502(format!("{error}")))?;
    let held = replicas_on(&ctx, node_id).await?;
    if held
        .iter()
        .any(|replica| by_this_console(replica.store_id, replica.group_id))
    {
        return Err(err_409(format!(
            "node {node_id} holds a replica of Group 0: remove it first, Group 0 changes its own members by hand"
        )));
    }
    let mut beyond = Vec::new();
    for replica in &held {
        let view = super::group_ops::group_view(&state, replica.store_id, replica.group_id).await?;
        if let Some((out, members, tolerated)) = view.loss_beyond_tolerance(replica.replica_id) {
            beyond.push(format!(
                "group {} of store {} ({out} of {members} members out, {tolerated} tolerated)",
                replica.group_id, replica.store_id
            ));
        }
    }
    if !beyond.is_empty() {
        return Err(err_409(format!(
            "deleting the KV server of node {node_id} takes more members out than a group tolerates: {}",
            beyond.join("; ")
        )));
    }
    let removals = futures::future::join_all(held.iter().map(|replica| {
        membership_operation::remove_or_follow(
            &ctx,
            (replica.store_id, replica.group_id),
            replica.replica_id,
            REMOVAL_WAIT,
        )
    }))
    .await;
    let mut going = Vec::new();
    for (replica, removal) in held.iter().zip(removals) {
        match removal.map_err(map_config_err)? {
            Removal::Done => {}
            Removal::Going => going.push(json!({
                "store_id": replica.store_id, "group_id": replica.group_id, "replica_id": replica.replica_id,
            })),
            Removal::Rested(operation) => return Err(err_409(membership_operation::rested(&operation))),
        }
    }
    if !going.is_empty() {
        let message = format!(
            "{} of node {node_id}'s replicas are still being deleted; delete the KV server again once their groups show the change done",
            going.len()
        );
        return Ok((
            StatusCode::ACCEPTED,
            Json(json!({"pending": going, "message": message})),
        )
            .into_response());
    }
    if !replicas_on(&ctx, node_id).await?.is_empty() {
        return Err(err_409(format!(
            "node {node_id} was given a replica while its replicas were deleted; delete the KV server again"
        )));
    }
    crate::services::remote::kv_action(&state, node_id, NodeServiceAction::Delete).await?;
    super::refresh_node_cache(&state, node_id).await;
    Ok(StatusCode::NO_CONTENT.into_response())
}

/// The replicas Group 0 records on the node.
async fn replicas_on(ctx: &OpContext, node_id: u64) -> Result<Vec<ReplicaValue>, Failure> {
    Ok(ctx
        .sysmd()
        .list_all_replicas()
        .await
        .map_err(|error| map_config_err(error.into()))?
        .into_iter()
        .filter(|replica| replica.node_id == node_id)
        .collect())
}
