// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! `DiskDB` instance deploy / restart / stop / delete handlers (R77).
//! These manage the `crowdb-diskdb` process lifecycle via
//! `lifecycle::deploy_diskdb_local` (local-fork
//! only; SSH is a C4 follow-up). The runtime REST proxy
//! (`/api/diskdb/*`) lives in `crate::diskdb`.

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
    /// Normal `DiskDB` heartbeat cadence, retained across service restart.
    #[serde(default)]
    pub keepalive_interval_secs: Option<std::num::NonZeroU32>,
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

#[cfg(target_os = "macos")]
fn ensure_local_ports_free(ports: [u16; 2]) -> Result<(), (StatusCode, Json<ErrorBody>)> {
    for port in ports {
        if std::net::TcpListener::bind(("127.0.0.1", port)).is_err() {
            return Err(err_409(format!("DiskDB listener port {port} is unavailable")));
        }
    }
    Ok(())
}

/// `POST /api/nodes/:id/diskdb/deploy` — spawn `crowdb-diskdb` on the
/// node's workspace. Registers a `ServerEntry` with
/// `service_type: Diskdb` and tracks the PID.
///
/// Local-fork only (mirrors `deploy_diskdb_local`); `node.host` is
/// used for URL construction but the process spawns on the console
/// host. SSH deploy is a follow-up (C4 status — see
/// `lib/crowdb-console-shared/src/lifecycle.rs`).
///
/// # Panics
/// Panics if the `RwLock` is poisoned.
///
/// # Errors
/// Returns `409` if a diskdb instance is already deployed on the
/// node, `404` if the node doesn't exist, `502` on spawn failure.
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

#[allow(clippy::too_many_lines)]
async fn deploy_diskdb(
    state: AppState,
    node_id: u64,
    body: DeployDiskdbBody,
) -> Result<(StatusCode, Json<DiskdbDeployResult>), (StatusCode, Json<ErrorBody>)> {
    super::remote::deploy(&state, node_id, &body).await
}

/// `POST /api/nodes/:id/diskdb/restart` — stop and redeploy the
/// diskdb instance on a node, preserving ports and binary path from
/// the persisted `ServerEntry`.
///
/// # Panics
/// Panics if the `RwLock` is poisoned.
///
/// # Errors
/// Returns `404` if no diskdb instance is registered on the node,
/// `502` on spawn/stop failure.
#[allow(clippy::too_many_lines)]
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

/// `POST /api/nodes/:id/diskdb/stop` — stop the diskdb process on a
/// node but keep its `ServerEntry` so it can be restarted later.
/// Mirrors `http_stop_node_server` for KV: stop process + clear PID
/// only; the deployment record is preserved for restart.
///
/// # Panics
/// Panics if the `RwLock` is poisoned.
///
/// # Errors
/// Returns `404` if no diskdb instance is registered, `400` if no
/// tracked PID, `502` on stop failure.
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

/// `DELETE /api/nodes/:id/diskdb` — stop the diskdb instance (if a
/// PID is tracked) and remove its `ServerEntry`. Best-effort stop:
/// if no PID is tracked (e.g. console restarted after deploy), the
/// entry is still removed. Mirrors `http_delete_node_server` for KV.
///
/// # Panics
/// Panics if the `RwLock` is poisoned.
///
/// # Errors
/// Returns `404` if no diskdb instance is registered on the node.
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
