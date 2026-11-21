// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

use crate::error::{err_500, err_502, map_config_err, map_persist_err, ErrorBody};
use crate::expand::Recursive;
use crate::physical::PhysicalBuilder;
use crate::state::AppState;
use axum::extract::{Path, Query, State};
use axum::http::StatusCode;
use axum::Json;
use crowdb_console_shared::cluster::{DiskGroupId, NodeId, RackId};
use crowdb_console_shared::config::{DiskEntry, DiskGroupEntry, NodeEntry, RackEntry};
use crowdb_console_shared::expand::RecursiveDepth;
use crowdb_console_shared::ops;
use serde::{Deserialize, Serialize};

// ── Physical tree: rack / node / server lifecycle (A3) ──────────────
//
// All handlers mutate the in-memory `ConsoleConfig` under `state.config`
// and persist via `state.persist()` before returning. Lock is held only
// for the synchronous mutation; the persist call writes a small TOML
// file (atomic rename) and runs without holding the lock.

#[derive(Debug, Deserialize)]
pub struct AddRackBody {
    id: RackId,
    #[serde(default)]
    name: String,
}

#[derive(Debug, Deserialize)]
pub struct NodeQuery {
    /// Optional `?rack_id=<id>` filter for `GET /api/nodes`.
    #[serde(default)]
    rack_id: Option<RackId>,
}

/// List all racks.
///
/// # Panics
/// Panics if the `RwLock` is poisoned.
///
/// # Errors
/// Returns `400` if `?recursive=` is malformed or out of range.
///
/// At `recursive=0` (or absent) returns a flat `Vec<RackEntry>`. At
/// `recursive>=1` returns a wrapper `{ items, truncated_at }` where
/// each item carries an optional `nodes` collection inflated up to the
/// requested depth (rack → node → store → group).
pub async fn http_list_racks(
    State(state): State<AppState>,
    Recursive(depth): Recursive,
) -> Json<serde_json::Value> {
    if matches!(depth, RecursiveDepth::None) {
        let cfg = state.config.read().unwrap();
        return Json(serde_json::to_value(&cfg.racks).expect("serialize racks"));
    }
    crate::physical::observation::refresh(&state).await;
    let snap = state.monitor_cache.snapshot().await;
    let cfg = state.config.read().unwrap();
    let pids = state.kv_pid_snapshot();
    let diskdb_pids = state.diskdb_pid_snapshot();
    let mut builder = PhysicalBuilder::new_with_diskdb_pids(&cfg, &snap, &pids, &diskdb_pids);
    let limit = depth.effective();
    let racks: Vec<_> = cfg.racks.iter().map(|r| builder.build_rack(r, limit)).collect();
    let trunc = builder.into_truncation();
    Json(serde_json::json!({
        "items": racks,
        "truncated_at": trunc.paths,
    }))
}

fn has_fully_running_group0(state: &AppState) -> bool {
    let replica_nodes = {
        let cfg = state.config.read().unwrap();
        cfg.group(0, 0).map(|group| {
            group
                .replicas
                .iter()
                .map(|replica| replica.node_id)
                .collect::<Vec<_>>()
        })
    };
    replica_nodes.is_some_and(|nodes| {
        !nodes.is_empty() && nodes.iter().all(|node_id| state.runtime_pid(node_id).is_some())
    })
}

/// Add a new rack.
///
/// # Panics
/// Panics if the `RwLock` is poisoned.
///
/// # Errors
/// Returns an error if rack addition or config persistence fails.
pub async fn http_add_rack(
    State(state): State<AppState>,
    Json(body): Json<AddRackBody>,
) -> Result<(StatusCode, Json<RackEntry>), (StatusCode, Json<ErrorBody>)> {
    let entry = RackEntry {
        id: body.id,
        name: body.name,
    };
    {
        let mut cfg = state.config.write().unwrap();
        cfg.add_rack(entry.clone()).map_err(map_config_err)?;
    }
    state.persist().map_err(map_persist_err)?;
    // Avoid the full retry budget before bootstrap or during partial shutdown.
    if has_fully_running_group0(&state) {
        if let Ok(ctx) = state.op_context().await {
            let value = crowdb_protocol::common::RackValue {
                status: crowdb_protocol::common::HwStatus::Up as i32,
                node_ids: Vec::new(),
                name: entry.name.clone(),
            };
            let _ = ctx.sysmd().add_rack(body.id, &value).await;
        }
    }
    Ok((StatusCode::CREATED, Json(entry)))
}

/// Remove a rack.
///
/// # Panics
/// Panics if the `RwLock` is poisoned.
///
/// # Errors
/// Returns an error if rack removal or config persistence fails.
pub async fn http_remove_rack(
    State(state): State<AppState>,
    Path(id): Path<u64>,
) -> Result<StatusCode, (StatusCode, Json<ErrorBody>)> {
    {
        let mut cfg = state.config.write().unwrap();
        cfg.remove_rack(id).map_err(map_config_err)?;
    }
    state.persist().map_err(map_persist_err)?;
    if has_fully_running_group0(&state) {
        if let Ok(ctx) = state.op_context().await {
            let _ = ctx.sysmd().remove_rack_cascade(id).await;
        }
    }
    Ok(StatusCode::NO_CONTENT)
}

/// List nodes, optionally filtered by rack ID.
///
/// # Panics
/// Panics if the `RwLock` is poisoned.
pub async fn http_list_nodes(
    State(state): State<AppState>,
    Query(q): Query<NodeQuery>,
    Recursive(_depth): Recursive,
) -> Json<Vec<NodeEntry>> {
    let cfg = state.config.read().unwrap();
    let nodes: Vec<NodeEntry> = match q.rack_id {
        Some(rack_id) => cfg
            .nodes
            .iter()
            .filter(|n| n.rack_id == rack_id)
            .cloned()
            .collect(),
        None => cfg.nodes.clone(),
    };
    Json(nodes)
}

/// Add a new node.
///
/// # Panics
/// Panics if the `RwLock` is poisoned.
///
/// # Errors
/// Returns an error if node addition or config persistence fails.
pub async fn http_add_node(
    State(state): State<AppState>,
    Json(entry): Json<NodeEntry>,
) -> Result<(StatusCode, Json<NodeEntry>), (StatusCode, Json<ErrorBody>)> {
    {
        let mut cfg = state.config.write().unwrap();
        cfg.add_node(entry.clone()).map_err(map_config_err)?;
    }
    state.persist().map_err(map_persist_err)?;
    state
        .prepare_node_workspace(entry.id.to_string())
        .map_err(|e| err_500(e.to_string()))?;
    if has_fully_running_group0(&state) {
        if let Ok(ctx) = state.op_context().await {
            let value = crowdb_protocol::common::NodeValue {
                status: crowdb_protocol::common::HwStatus::Up as i32,
                last_used_dg_id: 0,
                disk_group_ids: Vec::new(),
                status_changed_at_ms: 0,
                temp_failure_since_ms: None,
                management_host: entry.host.clone(),
                ssh_port: entry.ssh_port,
                ssh_user: entry.ssh_user.clone(),
                ssh_credential_ref: entry.ssh_credential_ref.clone(),
            };
            let _ = ctx.sysmd().add_node(entry.rack_id, entry.id, &value).await;
        }
    }
    Ok((StatusCode::CREATED, Json(entry)))
}

/// Remove a node.
///
/// # Panics
/// Panics if the `RwLock` is poisoned.
///
/// # Errors
/// Returns an error if node removal or config persistence fails.
pub async fn http_remove_node(
    State(state): State<AppState>,
    Path(id): Path<u64>,
) -> Result<StatusCode, (StatusCode, Json<ErrorBody>)> {
    let _operation = crate::services::node_removal(&state, id)?;
    let t0 = std::time::Instant::now();
    // Cascade-stop the server process and drop its deployment record +
    // topology before removing the node, so a direct DELETE /api/nodes/:id
    // does not orphan a running crowdb-paxos-kv-server. No-op when no server is
    // deployed (e.g. the UI already called DELETE .../server first).
    stop_and_remove_server_for_node(&state, id).await;
    let t_stop = t0.elapsed().as_millis();
    let rack_id = {
        let cfg = state.config.read().unwrap();
        cfg.nodes.iter().find(|n| n.id == id).map(|n| n.rack_id)
    };
    {
        let mut cfg = state.config.write().unwrap();
        cfg.remove_node(id).map_err(map_config_err)?;
    }
    state.persist().map_err(map_persist_err)?;
    crate::services::forget_plan(&state, id)?;
    let t_cfg = t0.elapsed().as_millis() - t_stop;
    // Refresh the monitor cache for remaining group-0 nodes and poll
    // until a post-election leader is observed, so the sysdata write
    // targets the new leader instead of a stale hint pointing at the
    // just-stopped node (which would trigger a 5s transport-error
    // retry cycle in the KV client).
    let leader_found = state.refresh_group0_leader(Some(id)).await;
    let t_refresh = t0.elapsed().as_millis() - t_stop - t_cfg;
    // Best-effort sysdata sync (non-blocking — config already committed).
    // Skip when refresh_group0_leader found no leader — e.g. deleting the
    // last node leaves no group-0 endpoint, and the RPC would retry against
    // a dead endpoint for 5s+ per attempt, blocking the DELETE response.
    if leader_found {
        if let (Some(rack_id), Ok(ctx)) = (rack_id, state.op_context().await) {
            let _ = ctx.sysmd().remove_node_cascade(rack_id, id).await;
        }
    }
    let t_sysmd = t0.elapsed().as_millis() - t_stop - t_cfg - t_refresh;
    state.monitor_cache.drop_node(&id).await;
    tracing::debug!(
        "http_remove_node: id={id} stop={}ms cfg={}ms refresh={}ms sysmd={}ms total={}ms",
        t_stop,
        t_cfg,
        t_refresh,
        t_sysmd,
        t0.elapsed().as_millis()
    );
    Ok(StatusCode::NO_CONTENT)
}

#[derive(Debug, Serialize)]
pub struct PingResult {
    /// `true` when the SSH handshake (or local-loopback equivalent) succeeded.
    ok: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    error: Option<String>,
}

/// `POST /api/nodes/:id/ping`. For SSH-enabled nodes runs the
/// `crowdb_console_shared::ssh::probe` handshake; for local-fork nodes (`ssh_user=""`)
/// the probe is a no-op success since `lifecycle::deploy_local` does
/// not require any reachability.
///
/// # Panics
/// Panics if the `RwLock` is poisoned.
///
/// # Errors
/// Returns an error if the node is not found.
pub async fn http_ping_node(
    State(state): State<AppState>,
    Path(id): Path<u64>,
) -> Result<Json<PingResult>, (StatusCode, Json<ErrorBody>)> {
    let mut node = {
        let cfg = state.config.read().unwrap();
        cfg.node(id).cloned().ok_or_else(|| {
            (
                StatusCode::NOT_FOUND,
                Json(ErrorBody {
                    error: format!("node {id} not found"),
                }),
            )
        })?
    };
    // An admitted node accepts this node's member key; its record names no key file.
    node.ssh_key = Some(crate::node::node_key_path(&state).to_string_lossy().into_owned());
    if !node.ssh_enabled() {
        return Ok(Json(PingResult {
            ok: true,
            error: None,
        }));
    }
    match crowdb_console_shared::ssh::probe(&node).await {
        Ok(()) => Ok(Json(PingResult {
            ok: true,
            error: None,
        })),
        Err(e) => Ok(Json(PingResult {
            ok: false,
            error: Some(format!("{e}")),
        })),
    }
}

// ── Rack detail ──────────────────────────────────────────────────────

/// `GET /api/racks/:rack_id`. Rack detail.
///
/// At `recursive=0` (or absent) the legacy shape `{id, name, nodes: [node_ids]}`
/// is preserved. At `recursive>=1` the response shape changes to
/// `{id, name, nodes: [<NodeView>], truncated_at: [...]}` where each
/// node inlines stores / groups up to the requested depth.
///
/// # Panics
/// Panics if the `RwLock` is poisoned.
///
/// # Errors
/// Returns `404` if the rack does not exist.
pub async fn http_get_rack(
    State(state): State<AppState>,
    Path(id): Path<u64>,
    Recursive(depth): Recursive,
) -> Result<Json<serde_json::Value>, (StatusCode, Json<ErrorBody>)> {
    let rack_id = id;
    if matches!(depth, RecursiveDepth::None) {
        let cfg = state.config.read().unwrap();
        let rack = cfg.racks.iter().find(|r| r.id == rack_id).ok_or_else(|| {
            (
                StatusCode::NOT_FOUND,
                Json(ErrorBody {
                    error: format!("rack {id} not found"),
                }),
            )
        })?;
        let node_ids: Vec<u64> = cfg
            .nodes
            .iter()
            .filter(|n| n.rack_id == rack_id)
            .map(|n| n.id)
            .collect();
        return Ok(Json(serde_json::json!({
            "id": rack.id,
            "name": rack.name,
            "nodes": node_ids,
        })));
    }
    crate::physical::observation::refresh(&state).await;
    let snap = state.monitor_cache.snapshot().await;
    let cfg = state.config.read().unwrap();
    let rack = cfg
        .racks
        .iter()
        .find(|r| r.id == rack_id)
        .ok_or_else(|| {
            (
                StatusCode::NOT_FOUND,
                Json(ErrorBody {
                    error: format!("rack {id} not found"),
                }),
            )
        })?
        .clone();
    let pids = state.kv_pid_snapshot();
    let diskdb_pids = state.diskdb_pid_snapshot();
    let mut builder = PhysicalBuilder::new_with_diskdb_pids(&cfg, &snap, &pids, &diskdb_pids);
    let view = builder.build_rack(&rack, depth.effective());
    let trunc = builder.into_truncation();
    let mut body = serde_json::to_value(&view).expect("serialize rack view");
    body["truncated_at"] = serde_json::to_value(&trunc.paths).expect("serialize truncated_at");
    Ok(Json(body))
}

/// `GET /api/racks/:rack_id/nodes`. List nodes under a specific rack.
///
/// At `recursive=0` returns a flat `Vec<NodeEntry>` (legacy shape). At
/// `recursive>=1` returns `{ items: [NodeView], truncated_at: [...] }`
/// with the per-node store / group tree inflated up to the depth cap.
///
/// # Panics
/// Panics if the `RwLock` is poisoned.
///
/// # Errors
/// Returns `404` if the rack does not exist.
pub async fn http_list_rack_nodes(
    State(state): State<AppState>,
    Path(rack_id): Path<u64>,
    Recursive(depth): Recursive,
) -> Result<Json<serde_json::Value>, (StatusCode, Json<ErrorBody>)> {
    let rack_id_num = rack_id;
    if matches!(depth, RecursiveDepth::None) {
        let cfg = state.config.read().unwrap();
        if !cfg.racks.iter().any(|r| r.id == rack_id_num) {
            return Err((
                StatusCode::NOT_FOUND,
                Json(ErrorBody {
                    error: format!("rack {rack_id} not found"),
                }),
            ));
        }
        let nodes: Vec<NodeEntry> = cfg
            .nodes
            .iter()
            .filter(|n| n.rack_id == rack_id_num)
            .cloned()
            .collect();
        return Ok(Json(serde_json::to_value(&nodes).expect("serialize nodes")));
    }
    crate::physical::observation::refresh(&state).await;
    let snap = state.monitor_cache.snapshot().await;
    let cfg = state.config.read().unwrap();
    if !cfg.racks.iter().any(|r| r.id == rack_id_num) {
        return Err((
            StatusCode::NOT_FOUND,
            Json(ErrorBody {
                error: format!("rack {rack_id} not found"),
            }),
        ));
    }
    let nodes: Vec<NodeEntry> = cfg
        .nodes
        .iter()
        .filter(|n| n.rack_id == rack_id_num)
        .cloned()
        .collect();
    let pids = state.kv_pid_snapshot();
    let diskdb_pids = state.diskdb_pid_snapshot();
    let mut builder = PhysicalBuilder::new_with_diskdb_pids(&cfg, &snap, &pids, &diskdb_pids);
    let limit = depth.effective();
    let views: Vec<_> = nodes.iter().map(|n| builder.build_node(n, limit)).collect();
    let trunc = builder.into_truncation();
    Ok(Json(serde_json::json!({
        "items": views,
        "truncated_at": trunc.paths,
    })))
}

/// `POST /api/racks/:rack_id/nodes`. Create a node under a specific rack.
///
/// # Panics
/// Panics if the `RwLock` is poisoned.
///
/// # Errors
/// Returns an error if node creation or config persistence fails.
pub async fn http_add_rack_node(
    State(state): State<AppState>,
    Path(rack_id): Path<u64>,
    Json(mut entry): Json<NodeEntry>,
) -> Result<(StatusCode, Json<NodeEntry>), (StatusCode, Json<ErrorBody>)> {
    entry.rack_id = rack_id;
    {
        let mut cfg = state.config.write().unwrap();
        cfg.add_node(entry.clone()).map_err(map_config_err)?;
    }
    state.persist().map_err(map_persist_err)?;
    state
        .prepare_node_workspace(entry.id.to_string())
        .map_err(|e| err_500(e.to_string()))?;
    // Avoid the full retry budget before bootstrap or during partial shutdown.
    if has_fully_running_group0(&state) {
        if let Ok(ctx) = state.op_context().await {
            let value = crowdb_protocol::common::NodeValue {
                status: crowdb_protocol::common::HwStatus::Up as i32,
                last_used_dg_id: 0,
                disk_group_ids: Vec::new(),
                status_changed_at_ms: 0,
                temp_failure_since_ms: None,
                management_host: entry.host.clone(),
                ssh_port: entry.ssh_port,
                ssh_user: entry.ssh_user.clone(),
                ssh_credential_ref: entry.ssh_credential_ref.clone(),
            };
            let _ = ctx.sysmd().add_node(entry.rack_id, entry.id, &value).await;
        }
    }
    Ok((StatusCode::CREATED, Json(entry)))
}

// ── Node detail ──────────────────────────────────────────────────────

/// `GET /api/nodes/:node_id`. Node detail including server status.
///
/// # Panics
/// Panics if the `RwLock` is poisoned.
///
/// # Errors
/// Returns `404` if the node does not exist.
pub async fn http_get_node(
    State(state): State<AppState>,
    Path(id): Path<u64>,
    Recursive(_depth): Recursive,
) -> Result<Json<serde_json::Value>, (StatusCode, Json<ErrorBody>)> {
    let node_id_num = id;
    crate::physical::observation::refresh(&state).await;
    let snap = state.monitor_cache.snapshot().await;
    let cfg = state.config.read().unwrap();
    let node = cfg.node(node_id_num).ok_or_else(|| {
        (
            StatusCode::NOT_FOUND,
            Json(ErrorBody {
                error: format!("node {id} not found"),
            }),
        )
    })?;
    let pids = state.kv_pid_snapshot();
    let diskdb_pids = state.diskdb_pid_snapshot();
    let mut builder = PhysicalBuilder::new_with_diskdb_pids(&cfg, &snap, &pids, &diskdb_pids);
    let view = builder.build_node(node, 0);
    Ok(Json(serde_json::to_value(view).expect("serialize node view")))
}

// ── Server lifecycle (node-addressed) ────────────────────────────────

pub use crate::services::observation::{http_list_servers, ServerSummary};

mod kv_process;
pub use kv_process::{http_get_node_server, http_restart_node_server, DeployResult};

#[derive(Debug, Serialize)]
pub struct StopResult {
    pub sent: bool,
}

/// `POST /api/nodes/:node_id/server/stop`. Stop the server on this node
/// but keep the deployment record so the console can restart / restore it.
///
/// # Panics
/// Panics if the `RwLock` is poisoned.
///
/// # Errors
/// Returns an error if the server is not found or has no tracked pid.
pub async fn http_stop_node_server(
    State(state): State<AppState>,
    Path(node_id): Path<u64>,
) -> Result<Json<StopResult>, (StatusCode, Json<ErrorBody>)> {
    crate::services::remote::kv_action(
        &state,
        node_id,
        crowdb_protocol::mgmt::node::NodeServiceAction::Stop,
    )
    .await?;
    Ok(Json(StopResult { sent: true }))
}

/// Stop the server process deployed on `node_id` (best-effort) and remove
/// its deployment record + topology from config. Returns `true` if a
/// server was deployed (and is now removed), `false` if no server was
/// deployed on the node. Does NOT persist — the caller persists. Does NOT
/// remove the node itself. Used by both `DELETE /api/nodes/:id/server`
/// and the node-delete cascade so a direct `DELETE /api/nodes/:id` does
/// not orphan a running crowdb-paxos-kv-server.
///
/// # Panics
/// Panics if the `RwLock` is poisoned.
async fn stop_and_remove_server_for_node(state: &AppState, node_id: u64) -> bool {
    use crowdb_console_shared::lifecycle;

    let (node, config_pid) = {
        let cfg = state.config.read().unwrap();
        if cfg.server_for_node(node_id).is_none() {
            return false;
        }
        (
            cfg.node(node_id).cloned(),
            cfg.server_for_node(node_id).and_then(|s| s.pid),
        )
    };
    // Prefer the in-memory runtime PID (set at deploy time); fall back
    // to the persisted config PID so we can still stop a server whose
    // process was spawned by a prior web-server instance.
    let pid = state.runtime_pid(node_id).or(config_pid);
    if let Some(pid) = pid {
        match node {
            Some(n) if n.ssh_enabled() => {
                let _ = crowdb_console_shared::ssh::stop_via_ssh(&n, pid)
                    .await
                    .unwrap_or(false);
            }
            _ => {
                // Send SIGTERM and reap the process in the background.
                // The server's graceful shutdown can take up to 10s
                // (shutdown_timeout_ms), and blocking here delays the
                // DELETE response until the process fully exits. The
                // node is removed from config below regardless — the
                // tree updates immediately. The background task ensures
                // the process is reaped (SIGKILL after 15s if needed)
                // so ports/WAL files are released for reuse.
                tokio::task::spawn_blocking(move || {
                    let _ = lifecycle::stop_pid(pid);
                });
            }
        }
    }
    {
        let mut cfg = state.config.write().unwrap();
        let _ = cfg.remove_server_for_node(node_id);
        cfg.purge_node_topology(node_id);
    }
    state.clear_runtime_pid(node_id);
    state.monitor_cache.drop_node(&node_id).await;
    true
}

/// `DELETE /api/nodes/:node_id/server`. Stop and remove the deployment
/// record. Returns 204 on success, 404 if no server is deployed, 409
/// if the node still hosts replicas in group-0 sysdata (require-empty).
///
/// # Panics
/// Panics if the `RwLock` is poisoned.
///
/// # Errors
/// Returns `404` if no server is deployed on this node; `409` if the
/// node still hosts replicas.
pub async fn http_delete_node_server(
    State(_state): State<AppState>,
    Path(_node_id): Path<u64>,
) -> Result<StatusCode, (StatusCode, Json<ErrorBody>)> {
    Err(crate::error::err_409(
        "Managed KV removal requires explicit node/Group 0 cleanup",
    ))
}

// ── Disk-group lifecycle ──────────────────────────────────────────

#[derive(Debug, Deserialize)]
pub struct AddDiskGroupBody {
    id: DiskGroupId,
    store_id: u64,
    group_id: u64,
    #[serde(default)]
    name: String,
}

/// `GET /api/nodes/:node_id/disk-groups`.
///
/// When group-0 is available, reads the authoritative disk-group list
/// from group-0 sysdata (the source of truth). Falls back to the
/// console config file only when group-0 is not reachable. The config
/// `name` field is merged in as metadata where available.
///
/// # Panics
/// Panics if the `RwLock` is poisoned.
///
/// # Errors
/// Returns `404` if the node does not exist.
pub async fn http_list_node_disk_groups(
    State(state): State<AppState>,
    Path(node_id): Path<NodeId>,
) -> Result<Json<Vec<DiskGroupEntry>>, (StatusCode, Json<ErrorBody>)> {
    let (rack_id, node_exists) = {
        let cfg = state.config.read().unwrap();
        let rack = cfg.nodes.iter().find(|n| n.id == node_id);
        (rack.map(|n| n.rack_id), cfg.nodes.iter().any(|n| n.id == node_id))
    };
    if !node_exists {
        return Err((
            StatusCode::NOT_FOUND,
            Json(ErrorBody {
                error: format!("node {node_id} not found"),
            }),
        ));
    }
    // Try group-0 first (authoritative source of truth), but only if
    // the cluster is initialized — avoids logging warnings on every
    // poll when group-0 doesn't exist yet.
    if crate::mgmt::group0_available(&state).await {
        if let Some(hw) = crate::mgmt::build_hardware_client(&state).await {
            if let Some(rack_id) = rack_id {
                match hw.list_disk_groups_on_node(rack_id, node_id).await {
                    Ok(g0_dgs) => {
                        // Merge config names as metadata, and include
                        // config-only DGs not yet synced to group-0 (the
                        // add handler's sysdata sync is best-effort, so a
                        // DG may exist in config before appearing in
                        // group-0). Conversely, filter out group-0 DGs
                        // no longer in config: the delete handler's
                        // group-0 cascade-remove is also best-effort, so
                        // a deleted DG can linger in group-0. Using config
                        // as the existence filter keeps add and delete
                        // consistent.
                        let cfg_dgs: Vec<DiskGroupEntry> = {
                            let cfg = state.config.read().unwrap();
                            cfg.disk_groups
                                .iter()
                                .filter(|dg| dg.node_id == node_id)
                                .cloned()
                                .collect()
                        };
                        let name_map: std::collections::HashMap<DiskGroupId, String> =
                            cfg_dgs.iter().map(|dg| (dg.id, dg.name.clone())).collect();
                        let cfg_ids: std::collections::HashSet<DiskGroupId> =
                            cfg_dgs.iter().map(|dg| dg.id).collect();
                        let g0_ids: std::collections::HashSet<DiskGroupId> =
                            g0_dgs.iter().map(|dg| dg.dg_id).collect();
                        let mut entries: Vec<DiskGroupEntry> = g0_dgs
                            .into_iter()
                            .filter(|dg| cfg_ids.contains(&dg.dg_id))
                            .map(|dg| DiskGroupEntry {
                                id: dg.dg_id,
                                rack_id: dg.rack_id,
                                node_id: dg.node_id,
                                name: name_map.get(&dg.dg_id).cloned().unwrap_or_default(),
                            })
                            .collect();
                        entries.extend(cfg_dgs.into_iter().filter(|dg| !g0_ids.contains(&dg.id)));
                        return Ok(Json(entries));
                    }
                    Err(e) => {
                        tracing::warn!(error = %e, node_id, "list_node_disk_groups: group-0 query failed; falling back to config");
                    }
                }
            }
        }
    }
    // Fallback: read from console config.
    let cfg = state.config.read().unwrap();
    Ok(Json(
        cfg.disk_groups
            .iter()
            .filter(|dg| dg.node_id == node_id)
            .cloned()
            .collect(),
    ))
}

/// `GET /api/nodes/:node_id/disk-groups/:dg_id`.
///
/// # Panics
/// Panics if the `RwLock` is poisoned.
///
/// # Errors
/// Returns `404` if the disk-group does not exist.
pub async fn http_get_node_disk_group(
    State(state): State<AppState>,
    Path((node_id, dg_id)): Path<(NodeId, DiskGroupId)>,
) -> Result<Json<DiskGroupEntry>, (StatusCode, Json<ErrorBody>)> {
    let cfg = state.config.read().unwrap();
    let dg = cfg
        .disk_groups
        .iter()
        .find(|dg| dg.node_id == node_id && dg.id == dg_id)
        .ok_or_else(|| {
            (
                StatusCode::NOT_FOUND,
                Json(ErrorBody {
                    error: format!("disk-group {dg_id} not found on node {node_id}"),
                }),
            )
        })?;
    Ok(Json(dg.clone()))
}

/// `POST /api/nodes/:node_id/disk-groups`.
///
/// # Panics
/// Panics if the `RwLock` is poisoned.
///
/// # Errors
/// Returns an error if disk-group addition or config persistence fails.
pub async fn http_add_node_disk_group(
    State(state): State<AppState>,
    Path(node_id): Path<NodeId>,
    Json(body): Json<AddDiskGroupBody>,
) -> Result<(StatusCode, Json<DiskGroupEntry>), (StatusCode, Json<ErrorBody>)> {
    crate::physical::disk_group::create(
        state,
        node_id,
        body.id,
        body.name,
        crowdb_protocol::common::BindMapValue {
            store_id: body.store_id,
            group_id: body.group_id,
        },
    )
    .await
}

/// `DELETE /api/nodes/:node_id/disk-groups/:dg_id`.
///
/// # Panics
/// Panics if the `RwLock` is poisoned.
///
/// # Errors
/// Returns an error if disk-group removal or config persistence fails.
pub async fn http_remove_node_disk_group(
    State(state): State<AppState>,
    Path((node_id, dg_id)): Path<(NodeId, DiskGroupId)>,
) -> Result<StatusCode, (StatusCode, Json<ErrorBody>)> {
    let ctx = state.op_context().await.map_err(|e| err_502(format!("{e}")))?;
    ops::hardware::remove_disk_group(&ctx, node_id, dg_id)
        .await
        .map_err(map_config_err)?;
    state.commit_op_context(&ctx).map_err(map_persist_err)?;
    Ok(StatusCode::NO_CONTENT)
}

// ── Disk lifecycle ────────────────────────────────────────────────

#[derive(Debug, Deserialize)]
pub struct AddDiskBody {
    disk_id: String,
    disk_type: String,
    capacity_bytes: u64,
    zone_size_bytes: u64,
    unit_size_bytes: u32,
    #[serde(default)]
    device_path: String,
}

/// `GET /api/nodes/:node_id/disk-groups/:dg_id/disks`.
///
/// When group-0 is available, reads the authoritative disk list from
/// group-0 sysdata. Falls back to the console config file only when
/// group-0 is not reachable.
///
/// # Panics
/// Panics if the `RwLock` is poisoned.
///
/// # Errors
/// Returns `404` if the disk-group does not exist.
#[allow(clippy::too_many_lines)]
pub async fn http_list_disks_in_group(
    State(state): State<AppState>,
    Path((node_id, dg_id)): Path<(NodeId, DiskGroupId)>,
) -> Result<Json<Vec<DiskEntry>>, (StatusCode, Json<ErrorBody>)> {
    // Resolve rack_id from config (needed for the group-0 key path).
    let rack_id = {
        let cfg = state.config.read().unwrap();
        cfg.nodes.iter().find(|n| n.id == node_id).map(|n| n.rack_id)
    };
    // Try group-0 first (authoritative source of truth), but only if
    // the cluster is initialized.
    if crate::mgmt::group0_available(&state).await {
        if let Some(hw) = crate::mgmt::build_hardware_client(&state).await {
            if let Some(rack_id) = rack_id {
                match hw.list_disks_in_group(rack_id, node_id, dg_id).await {
                    Ok(g0_disks) => {
                        // Merge config-only disks not yet synced to group-0
                        // (the add handler's sysdata sync is best-effort).
                        // Conversely, filter out group-0 disks no longer in
                        // config: the delete handler's group-0 cascade-remove
                        // is also best-effort, so a deleted disk can linger
                        // in group-0. Config is the existence filter.
                        // Normalize config disk IDs to dashed format for
                        // dedup comparison — config stores the raw client
                        // string (bare hex), group-0 uses `{high:016x}-{low:016x}`.
                        let cfg_disks: Vec<DiskEntry> = {
                            let cfg = state.config.read().unwrap();
                            cfg.disks
                                .iter()
                                .filter(|d| d.disk_group_id == dg_id && d.node_id == node_id)
                                .cloned()
                                .collect()
                        };
                        let cfg_ids: std::collections::HashSet<String> = cfg_disks
                            .iter()
                            .filter_map(|d| {
                                <crowdb_protocol::common::DiskId as crowdb_protocol::DiskIdExt>::from_display_string(&d.disk_id)
                                    .ok()
                                    .map(|id| {
                                        crowdb_protocol::DiskIdExt::to_display_string(&id)
                                    })
                            })
                            .collect();
                        let g0_ids: std::collections::HashSet<String> = g0_disks
                            .iter()
                            .map(|(id, _)| crowdb_protocol::DiskIdExt::to_display_string(id))
                            .collect();
                        let mut entries: Vec<DiskEntry> = g0_disks
                            .into_iter()
                            .filter(|(id, _)| {
                                cfg_ids.contains(&crowdb_protocol::DiskIdExt::to_display_string(id))
                            })
                            .map(|(disk_id, val)| {
                                let unit_size = u64::from(val.unit_size_bytes);
                                DiskEntry {
                                    disk_id: crowdb_protocol::DiskIdExt::to_display_string(&disk_id),
                                    disk_group_id: dg_id,
                                    rack_id,
                                    node_id,
                                    disk_type: disk_type_proto_to_str(val.disk_type),
                                    capacity_bytes: val.capacity_units * unit_size,
                                    zone_size_bytes: val.zone_size_units * unit_size,
                                    unit_size_bytes: val.unit_size_bytes,
                                    device_path: val.device_path,
                                }
                            })
                            .collect();
                        entries.extend(cfg_disks.into_iter().filter_map(|mut d| {
                            let normalized =
                                <crowdb_protocol::common::DiskId as crowdb_protocol::DiskIdExt>::from_display_string(&d.disk_id)
                                    .ok()
                                    .map(|id| {
                                        crowdb_protocol::DiskIdExt::to_display_string(&id)
                                    });
                            if let Some(ref norm) = normalized {
                                if g0_ids.contains(norm) {
                                    return None;
                                }
                                d.disk_id.clone_from(norm);
                            }
                            Some(d)
                        }));
                        return Ok(Json(entries));
                    }
                    Err(e) => {
                        tracing::warn!(error = %e, node_id, dg_id, "list_disks_in_group: group-0 query failed; falling back to config");
                    }
                }
            }
        }
    }
    // Fallback: read from console config.
    let cfg = state.config.read().unwrap();
    if !cfg
        .disk_groups
        .iter()
        .any(|dg| dg.node_id == node_id && dg.id == dg_id)
    {
        return Err((
            StatusCode::NOT_FOUND,
            Json(ErrorBody {
                error: format!("disk-group {dg_id} not found on node {node_id}"),
            }),
        ));
    }
    Ok(Json(
        cfg.disks
            .iter()
            .filter(|d| d.disk_group_id == dg_id && d.node_id == node_id)
            .cloned()
            .collect(),
    ))
}

/// Map a proto `DiskType` i32 to the console string representation.
fn disk_type_proto_to_str(disk_type: i32) -> String {
    match disk_type {
        0 => "Hdd",
        1 => "Ssd",
        2 => "ZONE_SSD",
        3 => "SMR_HDD",
        _ => "Unknown",
    }
    .to_string()
}

/// `GET /api/nodes/:node_id/disk-groups/:dg_id/disks/:disk_id`.
///
/// # Panics
/// Panics if the `RwLock` is poisoned.
///
/// # Errors
/// Returns `404` if the disk does not exist.
pub async fn http_get_disk(
    State(state): State<AppState>,
    Path((node_id, dg_id, disk_id)): Path<(NodeId, DiskGroupId, String)>,
) -> Result<Json<DiskEntry>, (StatusCode, Json<ErrorBody>)> {
    let cfg = state.config.read().unwrap();
    let disk = cfg
        .disks
        .iter()
        .find(|d| d.node_id == node_id && d.disk_group_id == dg_id && d.disk_id == disk_id)
        .ok_or_else(|| {
            (
                StatusCode::NOT_FOUND,
                Json(ErrorBody {
                    error: format!("disk {disk_id} not found"),
                }),
            )
        })?;
    Ok(Json(disk.clone()))
}

/// `POST /api/nodes/:node_id/disk-groups/:dg_id/disks`.
///
/// # Panics
/// Panics if the `RwLock` is poisoned.
///
/// # Errors
/// Returns an error if disk addition or config persistence fails.
pub async fn http_add_disk(
    State(state): State<AppState>,
    Path((node_id, dg_id)): Path<(NodeId, DiskGroupId)>,
    Json(body): Json<AddDiskBody>,
) -> Result<(StatusCode, Json<DiskEntry>), (StatusCode, Json<ErrorBody>)> {
    crate::physical::disk::validate_metadata_only(&state, [&body.device_path])?;
    let ctx = state.op_context().await.map_err(|e| err_502(format!("{e}")))?;
    let input = ops::hardware::AddDiskInput {
        disk_id: body.disk_id,
        disk_type: body.disk_type,
        capacity_bytes: body.capacity_bytes,
        zone_size_bytes: body.zone_size_bytes,
        unit_size_bytes: body.unit_size_bytes,
        device_path: body.device_path,
    };
    let entry = ops::hardware::add_disk_to_group0(&ctx, node_id, dg_id, &input)
        .await
        .map_err(map_config_err)?;
    crate::physical::disk::persist_added(&state, std::slice::from_ref(&entry)).await?;
    Ok((StatusCode::CREATED, Json(entry)))
}

/// `POST /api/nodes/:node_id/disk-groups/:dg_id/disks/batch`.
/// Validate all inputs and commit disk records with their parent membership
/// under one Group-0 hierarchy revision before reporting success.
///
/// # Panics
/// Panics if the `RwLock` is poisoned.
///
/// # Errors
/// Returns `404` if the disk-group doesn't exist, `400` on the
/// first invalid disk input, `409` on a duplicate `disk_id` (in
/// config or within the batch).
pub async fn http_add_disks_batch(
    State(state): State<AppState>,
    Path((node_id, dg_id)): Path<(NodeId, DiskGroupId)>,
    Json(body): Json<AddDisksBatchBody>,
) -> Result<(StatusCode, Json<AddDisksBatchResult>), (StatusCode, Json<ErrorBody>)> {
    crate::physical::disk::validate_metadata_only(&state, body.disks.iter().map(|disk| &disk.device_path))?;
    let ctx = state.op_context().await.map_err(|e| err_502(format!("{e}")))?;
    let inputs: Vec<ops::hardware::AddDiskInput> = body
        .disks
        .into_iter()
        .map(|d| ops::hardware::AddDiskInput {
            disk_id: d.disk_id,
            disk_type: d.disk_type,
            capacity_bytes: d.capacity_bytes,
            zone_size_bytes: d.zone_size_bytes,
            unit_size_bytes: d.unit_size_bytes,
            device_path: d.device_path,
        })
        .collect();
    let added = ops::hardware::add_disks_to_group0(&ctx, node_id, dg_id, &inputs)
        .await
        .map_err(map_config_err)?;
    crate::physical::disk::persist_added(&state, &added).await?;
    Ok((
        StatusCode::CREATED,
        Json(AddDisksBatchResult {
            added,
            sysdata_errors: Vec::new(),
        }),
    ))
}

#[derive(Debug, Deserialize)]
pub struct AddDisksBatchBody {
    pub disks: Vec<AddDiskBody>,
}

#[derive(Debug, Serialize)]
pub struct AddDisksBatchResult {
    pub added: Vec<DiskEntry>,
    pub sysdata_errors: Vec<String>,
}

/// `DELETE /api/nodes/:node_id/disk-groups/:dg_id/disks/:disk_id`.
///
/// # Panics
/// Panics if the `RwLock` is poisoned.
///
/// # Errors
/// Returns an error if disk removal or config persistence fails.
pub async fn http_remove_disk(
    State(state): State<AppState>,
    Path((node_id, dg_id, disk_id)): Path<(NodeId, DiskGroupId, String)>,
) -> Result<StatusCode, (StatusCode, Json<ErrorBody>)> {
    let ctx = state.op_context().await.map_err(|e| err_502(format!("{e}")))?;
    ops::hardware::remove_disk(&ctx, node_id, dg_id, &disk_id)
        .await
        .map_err(map_config_err)?;
    state.commit_op_context(&ctx).map_err(map_persist_err)?;
    Ok(StatusCode::NO_CONTENT)
}
