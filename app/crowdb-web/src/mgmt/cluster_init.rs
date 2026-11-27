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

/// `POST /api/cluster/init` — have this node's monitor bootstrap the system
/// group (store 0, group 0) on the selected nodes and publish the hardware and
/// KV topology to Group 0. Answers `202` once the monitor accepted the prepared
/// bootstrap; progress and execution errors are read from
/// `/api/cluster/initialization`.
///
/// # Errors
/// Returns `409` while another initialization runs or when the members differ
/// from an already prepared bootstrap, `502` if the monitor cannot be reached.
pub(crate) async fn http_cluster_init(
    State(state): State<AppState>,
    Json(body): Json<ClusterInitBody>,
) -> Result<(StatusCode, Json<serde_json::Value>), (StatusCode, Json<ErrorBody>)> {
    let _operation = crate::services::Operation::claim(&state, vec!["cluster/init".into()])?;
    let progress = crate::node::initialization::trigger(&state, &body.nodes, body.create_data_group).await?;
    Ok((StatusCode::ACCEPTED, Json(progress)))
}
