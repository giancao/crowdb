// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! Cluster initialization and optional first data group provisioning.

use crate::error::ErrorBody;
use crate::state::AppState;
use axum::extract::State;
use axum::http::StatusCode;
use axum::Json;
use serde::Deserialize;

/// Request body for `POST /api/cluster/init`.
#[derive(Debug, Deserialize)]
pub(crate) struct ClusterInitBody {
    /// Node IDs to include in the system group (store 0, group 0).
    /// Must be non-empty. For a single node, group 0 self-elects.
    /// For multiple nodes, remotes are wired and election starts after.
    pub nodes: Vec<u64>,
    /// Console bootstrap includes an ordinary data group on the same nodes.
    /// Omitted by callers that manage their data topology separately.
    #[serde(default)]
    pub create_data_group: Option<bool>,
}

/// `POST /api/cluster/init` — initialize the cluster by bootstrapping
/// the system group (store 0, group 0) on the selected nodes, wiring
/// remotes, and writing hardware + KV topology into group-0 sysdata.
///
/// Delegates to `ops::cluster::init` which handles the 5-phase
/// bootstrap (system/init, remote wiring, config update, topology
/// write). The handler retains web-specific concerns: monitor cache
/// refresh after init so health badges reflect the new state.
/// Node-managed deployments return `202` after monitor acceptance; progress
/// and execution errors are available from `/api/cluster/initialization`.
///
/// # Errors
/// Returns `502` if a node is unreachable or `system/init` fails,
/// `500` if config persistence fails.
pub(crate) async fn http_cluster_init(
    State(state): State<AppState>,
    Json(body): Json<ClusterInitBody>,
) -> Result<(StatusCode, Json<serde_json::Value>), (StatusCode, Json<ErrorBody>)> {
    let _operation = crate::services::Operation::claim(&state, vec!["cluster/init".into()])?;
    let progress = crate::node::initialization::trigger(&state, &body.nodes, body.create_data_group).await?;
    Ok((StatusCode::ACCEPTED, Json(progress)))
}
