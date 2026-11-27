// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! `DiskDB` instance deploy / restart / stop / delete handlers (R77). The
//! node's monitor owns the `crowdb-diskdb` process; these handlers send it the
//! request (`super::remote`, `crate::services::remote`). The runtime REST
//! proxy (`/api/diskdb/*`) lives in `crate::diskdb`.

use axum::extract::{Path, State};
use axum::http::StatusCode;
use axum::Json;
use serde::{Deserialize, Serialize};

use crate::error::{err_400, err_500, ErrorBody};
use crate::state::AppState;

#[derive(Debug, Deserialize)]
pub struct DeployDiskdbBody {
    pub rpc_port: u16,
    /// HTTP listener; omitted values use the protocol default.
    #[serde(default)]
    pub http_port: Option<u16>,
}

pub(super) fn validate_diskdb_ports(
    body: &DeployDiskdbBody,
) -> Result<(u16, u16), (StatusCode, Json<ErrorBody>)> {
    let http = body.http_port.unwrap_or(crowdb_protocol::DISKDB_HTTP_BASE);
    if http == 0 || body.rpc_port == 0 || http == body.rpc_port {
        return Err(err_400("DiskDB HTTP and RPC ports must be distinct and nonzero"));
    }
    Ok((http, body.rpc_port))
}

/// `POST /api/nodes/:id/diskdb/deploy` — have the node's monitor start
/// `crowdb-diskdb` and register its `ServerEntry` with `service_type: Diskdb`.
/// The request is carried out even if the caller goes away.
///
/// # Errors
/// Returns `409` if a diskdb instance is already deployed on the node or
/// another operation holds the node, `404` if the node doesn't exist, and the
/// monitor's refusal or the failure to reach it.
pub async fn http_deploy_diskdb(
    State(state): State<AppState>,
    Path(node_id): Path<u64>,
    Json(body): Json<DeployDiskdbBody>,
) -> Result<(StatusCode, Json<DiskdbDeployResult>), (StatusCode, Json<ErrorBody>)> {
    let operation = crate::services::Operation::claim(&state, vec![format!("node/{node_id}")])?;
    tokio::spawn(async move {
        let _operation = operation;
        deploy_diskdb(state, node_id, body).await
    })
    .await
    .map_err(|error| err_500(format!("DiskDB lifecycle task failed: {error}")))?
}

async fn deploy_diskdb(
    state: AppState,
    node_id: u64,
    body: DeployDiskdbBody,
) -> Result<(StatusCode, Json<DiskdbDeployResult>), (StatusCode, Json<ErrorBody>)> {
    super::remote::deploy(&state, node_id, &body).await
}

/// `POST /api/nodes/:id/diskdb/restart` — have the node's monitor restart
/// the diskdb instance on the listeners of its `ServerEntry`.
///
/// # Errors
/// Returns `404` if no diskdb instance is registered on the node, and the
/// monitor's refusal or the failure to reach it.
pub async fn http_restart_diskdb(
    State(state): State<AppState>,
    Path(node_id): Path<u64>,
) -> Result<Json<DiskdbDeployResult>, (StatusCode, Json<ErrorBody>)> {
    // The lifecycle claims both node and service in its shared executor.
    tokio::spawn(async move { restart_diskdb(state, node_id).await })
        .await
        .map_err(|error| err_500(format!("DiskDB lifecycle task failed: {error}")))?
}

async fn restart_diskdb(
    state: AppState,
    node_id: u64,
) -> Result<Json<DiskdbDeployResult>, (StatusCode, Json<ErrorBody>)> {
    super::remote::restart(&state, node_id).await
}

/// `POST /api/nodes/:id/diskdb/stop` — have the node's monitor stop the
/// diskdb process; its `ServerEntry` stays, so it can be restarted.
///
/// # Errors
/// Returns `404` if no diskdb instance is registered, and the monitor's
/// refusal or the failure to reach it.
pub async fn http_stop_diskdb(
    State(state): State<AppState>,
    Path(node_id): Path<u64>,
) -> Result<Json<crate::lifecycle::StopResult>, (StatusCode, Json<ErrorBody>)> {
    let _ = crate::services::remote::act(
        &state,
        &format!("diskdb-{node_id}"),
        crowdb_protocol::mgmt::node::NodeServiceAction::Stop,
    )
    .await?;
    Ok(Json(crate::lifecycle::StopResult { sent: true }))
}

/// `DELETE /api/nodes/:id/diskdb` — have the node's monitor stop the diskdb
/// instance and remove its registration.
///
/// # Errors
/// Returns `404` if no diskdb instance is registered on the node, and the
/// monitor's refusal or the failure to reach it.
pub async fn http_delete_diskdb(
    State(state): State<AppState>,
    Path(node_id): Path<u64>,
) -> Result<StatusCode, (StatusCode, Json<ErrorBody>)> {
    let _ = crate::services::remote::act(
        &state,
        &format!("diskdb-{node_id}"),
        crowdb_protocol::mgmt::node::NodeServiceAction::Delete,
    )
    .await?;
    Ok(StatusCode::NO_CONTENT)
}

#[derive(Debug, Serialize)]
pub struct DiskdbDeployResult {
    pub node_id: u64,
    /// Public crowdb-rpc endpoint used by `DiskDB` clients.
    pub endpoint: String,
    pub pid: u32,
}
