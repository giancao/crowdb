// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! Disk operations of a node over HTTP. The handlers parse the request,
//! bring this node's key and cluster binding, call the shared disk
//! operations and answer with what those return.

pub(crate) mod backing;
pub(crate) mod candidates;
pub(crate) mod files;
pub(crate) mod lifecycle;
pub(crate) mod online;
pub(crate) mod rejoin;
pub(crate) mod supplied;

use axum::{
    extract::{Path, State},
    http::StatusCode,
    Json,
};
use crowdb_console_shared::deployment::admission::{local_control, remote_control};
use crowdb_console_shared::ops::disk::{self, Credentials, DiskAccess, DiskError};
use crowdb_paxos_kv_client::HardwareClient;
use crowdb_protocol::key::DiskKey;
use crowdb_protocol::mgmt::node::{storage::DiskInventory, NodeControl};

use crate::{
    error::{err_400, err_404, err_409, err_502, map_config_err, ErrorBody},
    state::AppState,
};

type Failure = (StatusCode, Json<ErrorBody>);

/// How the refusal of a disk operation is answered.
pub(super) fn failure(error: DiskError) -> Failure {
    match error {
        DiskError::Invalid(reason) => err_400(reason),
        DiskError::NotFound(reason) => err_404(reason),
        DiskError::Refused(reason) | DiskError::NotReady(reason) => err_409(reason),
        DiskError::Unconfirmed(reason) => err_502(reason),
    }
}

/// Group 0 as the console of this node reaches it.
pub(super) async fn hardware(state: &AppState) -> Result<HardwareClient, Failure> {
    if state.node_monitor_url.is_none() {
        return Err(err_404("Node monitor is not configured"));
    }
    crate::mgmt::build_hardware_client(state)
        .await
        .ok_or_else(|| err_409("Storage operations are waiting for Group 0"))
}

/// What this console brings to an operation that asks the monitor of a
/// node: Group 0, the cluster this node is bound to, and this node's own
/// key. `waiting` is said while the node has no binding.
pub(super) async fn access(state: &AppState, waiting: &str) -> Result<DiskAccess, Failure> {
    if state.node_monitor_url.is_none() {
        return Err(err_404("Node monitor is not configured"));
    }
    let binding = crate::node::cluster_binding(state)?.ok_or_else(|| err_409(waiting))?;
    Ok(DiskAccess {
        hardware: hardware(state).await?,
        cluster_id: binding.bootstrap.cluster_id,
        credentials: Credentials {
            key: Some(super::node_key_path(state).to_string_lossy().into_owned()),
            password: None,
        },
    })
}

/// Group 0 and the key of `disk` in `group` on `node`.
pub(super) async fn disk_at(
    state: &AppState,
    node: u64,
    group: u64,
    disk: &str,
) -> Result<(HardwareClient, DiskKey), Failure> {
    disk::disk_id(disk).map_err(failure)?;
    let hardware = hardware(state).await?;
    let key = disk::disk_key(&hardware, node, group, disk)
        .await
        .map_err(failure)?;
    Ok((hardware, key))
}

pub(crate) async fn local(State(state): State<AppState>) -> Result<Json<DiskInventory>, Failure> {
    if state.node_monitor_url.is_none() {
        return Err(err_404("Node monitor is not configured"));
    }
    let value = local_control(&super::control_socket(), &NodeControl::DiskInventory)
        .await
        .map_err(map_config_err)?;
    serde_json::from_value(value)
        .map(Json)
        .map_err(|error| err_502(error.to_string()))
}

pub(crate) async fn remote(
    State(state): State<AppState>,
    Path(id): Path<u64>,
) -> Result<Json<DiskInventory>, Failure> {
    let node = remote_node(&state, id)?;
    let value = remote_control(&node, &NodeControl::DiskInventory)
        .await
        .map_err(map_config_err)?;
    serde_json::from_value(value)
        .map(Json)
        .map_err(|error| err_502(error.to_string()))
}

pub(super) fn remote_node(
    state: &AppState,
    id: u64,
) -> Result<crowdb_console_shared::config::NodeEntry, Failure> {
    if state.node_monitor_url.is_none() {
        return Err(err_404("Node monitor is not configured"));
    }
    let mut node = state
        .config
        .read()
        .map_err(|error| err_502(error.to_string()))?
        .node(id)
        .cloned()
        .ok_or_else(|| err_404("Node not found"))?;
    node.ssh_key = Some(super::node_key_path(state).to_string_lossy().into_owned());
    Ok(node)
}
