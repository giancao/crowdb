// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! Cancellation-safe KV deployment and restart.

use axum::{
    extract::{Path, State},
    http::StatusCode,
    Json,
};
use crowdb_console_shared::{cluster::NodeId, config::ServerEntry};
use serde::Serialize;

use crate::{
    error::{err_500, err_502, ErrorBody},
    expand::Recursive,
    state::AppState,
};

#[derive(Debug, Serialize)]
pub struct DeployResult {
    node_id: NodeId,
    mgmt_url: String,
    rpc_url: String,
    pid: u32,
}

/// `GET /api/nodes/:node_id/server`. Runtime info; 404 if not deployed.
///
/// # Panics
/// Panics if the `RwLock` is poisoned.
///
/// # Errors
/// Returns `404` if no server is deployed on this node.
pub async fn http_get_node_server(
    State(state): State<AppState>,
    Path(node_id): Path<u64>,
    Recursive(_depth): Recursive,
) -> Result<Json<ServerEntry>, (StatusCode, Json<ErrorBody>)> {
    let mut entry = {
        let cfg = state.config.read().unwrap();
        cfg.server_for_node(node_id).cloned().ok_or_else(|| {
            (
                StatusCode::NOT_FOUND,
                Json(ErrorBody {
                    error: format!("no server deployed on node {node_id}"),
                }),
            )
        })?
    };
    entry.pid = state.runtime_pid(node_id);
    Ok(Json(entry))
}

/// `POST /api/nodes/:node_id/server/restart`. Stop the tracked
/// `crowdb-paxos-kv-server` process on this node (if any) and immediately
/// re-deploy on the same ports recorded in the `ServerEntry`. The
/// binary path falls back to `CROWDB_PAXOS_KV_SERVER_BIN` / `"crowdb-paxos-kv-server"`
/// the same way the initial deploy does when no `binary` override
/// is supplied. Returns the new `DeployResult`.
///
/// Idempotent in the sense that calling it when no process is
/// currently running still performs a deploy (so an operator can
/// recover from an out-of-band crash).
///
/// # Panics
/// Panics if the `RwLock` is poisoned.
///
/// # Errors
/// Returns `404` if no server is registered for this node, `502` if
/// the SSH/local restart cycle fails.
pub async fn http_restart_node_server(
    State(state): State<AppState>,
    Path(node_id): Path<u64>,
) -> Result<Json<DeployResult>, (StatusCode, Json<ErrorBody>)> {
    let operation = crate::services::Operation::claim(&state, vec![format!("node/{node_id}")])?;
    tokio::spawn(async move {
        let _operation = operation;
        restart_node_server(state, node_id).await
    })
    .await
    .map_err(|error| err_500(format!("KV lifecycle task failed: {error}")))?
}

async fn restart_node_server(
    state: AppState,
    node_id: u64,
) -> Result<Json<DeployResult>, (StatusCode, Json<ErrorBody>)> {
    let reply = crate::services::remote::kv_action(
        &state,
        node_id,
        crowdb_protocol::mgmt::node::NodeServiceAction::Restart,
    )
    .await?;
    let config = state.config.read().map_err(|error| err_502(error.to_string()))?;
    let entry = config
        .server_for_node(node_id)
        .ok_or_else(|| crate::error::err_404("KV service not found"))?;
    Ok(Json(DeployResult {
        node_id,
        mgmt_url: entry.url.clone(),
        rpc_url: entry.rpc_url.clone().unwrap_or_default(),
        pid: reply["pid"]
            .as_u64()
            .and_then(|pid| u32::try_from(pid).ok())
            .ok_or_else(|| err_502("Monitor returned no KV PID"))?,
    }))
}
