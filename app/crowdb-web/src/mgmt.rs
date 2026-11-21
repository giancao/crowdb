// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! Logical tree: store and group planes (A5/A6).
//!
//! Key work: orchestrated store create/delete and group create/delete
//! built on top of the A4 per-node primitives. Reads aggregate from
//! the monitor cache; writes fan out to every listed node.

mod cluster_init;
mod group_ops;
pub(crate) mod membership_change;
pub(crate) mod membership_operation;
mod replica_ops;
mod store_ops;

pub(crate) use cluster_init::http_cluster_init;
pub(crate) use group_ops::{
    http_add_group, http_free_ids, http_get_group, http_list_groups, http_remove_group,
};
#[cfg(feature = "test-util")]
pub use group_ops::{project_group_for_tests, project_group_with_others_for_tests};
pub(crate) use replica_ops::{
    http_add_replica, http_cancel_change, http_get_replica, http_list_replicas, http_remove_replica,
    http_replace_replica, http_retry_change,
};
pub(crate) use store_ops::{http_add_store, http_get_store, http_list_stores, http_remove_store};

use crate::error::{err_500, err_502, ErrorBody};
use crate::state::AppState;
use axum::extract::{Path, Query, State};
use axum::http::StatusCode;
use axum::Json;
use crowdb_console_shared::clients::http::ServerClient;
use crowdb_console_shared::cluster::{NodeHealth, NodeId};
use crowdb_console_shared::MetricsResponse;
use serde::Deserialize;
use std::collections::HashSet;

// ── Shared helpers ───────────────────────────────────────────────────

pub(crate) fn mgmt_url_for_node(
    state: &AppState,
    node_id: NodeId,
) -> Result<String, (StatusCode, Json<ErrorBody>)> {
    let cfg = state.config.read().unwrap();
    let entry = cfg
        .server_for_node(node_id)
        .ok_or_else(|| err_502(format!("node {node_id} has no deployed server")))?;
    Ok(entry.url.clone())
}

pub(crate) fn build_server_client(url: String) -> Result<ServerClient, (StatusCode, Json<ErrorBody>)> {
    ServerClient::new(url).map_err(|e| err_500(format!("client build: {e}")))
}

/// Check whether the cluster is initialized (group 0 exists and is ready
/// on at least one reachable node). Returns `true` if the topology
/// cutover has been finalized, or if no nodes are deployed yet (first-run
/// scenario where the console itself drives init).
pub(crate) async fn cluster_initialized(state: &AppState) -> bool {
    let node_ids: Vec<NodeId> = {
        let cfg = state.config.read().unwrap();
        cfg.servers.iter().filter_map(|s| s.node_id).collect()
    };
    if node_ids.is_empty() {
        return true; // No servers deployed yet; allow first-run flows.
    }
    for nid in &node_ids {
        // Skip stopped servers — no runtime pid means not running.
        if state.runtime_pid(*nid).is_none() {
            continue;
        }
        let Ok(url) = mgmt_url_for_node(state, *nid) else {
            continue;
        };
        let Ok(client) = build_server_client(url) else {
            continue;
        };
        if let Ok(stores) = client.list_stores().await {
            if stores.iter().any(|s| s.store_id == 0) {
                return true;
            }
        }
    }
    // If no node has group 0, but group 0 exists in the console
    // config, treat it as initialized (covers restart-before-finalize).
    let cfg = state.config.read().unwrap();
    cfg.group(0, 0).is_some()
}

pub(crate) async fn refresh_node_cache(state: &AppState, node_id: NodeId) {
    // KV processes belong to their monitor's PID namespace; their management
    // endpoint supplies liveness without a host-local PID.
    let url = {
        let cfg = state.config.read().unwrap();
        cfg.server_for_node(node_id).map(|s| s.url.clone())
    };
    if let Some(url) = url {
        if let Ok(client) = ServerClient::new(&url) {
            match client.topology().await {
                Ok(stores) => {
                    let new_stores =
                        crowdb_console_shared::monitor::legacy_topology_to_node_stores(node_id, &stores);
                    let (merged, still_recovering) = {
                        let snap = state.monitor_cache.snapshot().await;
                        if let Some(old) = snap.get(&node_id) {
                            if old.recovering {
                                let mut merged = old.stores.clone();
                                let mut all_confirmed = true;
                                for (sid, ns) in &new_stores {
                                    merged.insert(*sid, ns.clone());
                                }
                                for old_sid in old.stores.keys() {
                                    if !new_stores.contains_key(old_sid) {
                                        all_confirmed = false;
                                        break;
                                    }
                                }
                                (merged, !all_confirmed)
                            } else {
                                (new_stores, false)
                            }
                        } else {
                            (new_stores, false)
                        }
                    };
                    let rec = crowdb_console_shared::monitor::NodeRecord {
                        health: NodeHealth::Up,
                        last_seen_ms: 1,
                        stores: merged,
                        last_error: None,
                        recovering: still_recovering,
                    };
                    state.monitor_cache.set_node_report(node_id, rec).await;
                }
                Err(e) => {
                    // A monitor starts KV when its node joins a cluster. With no
                    // cluster bound and no earlier sighting, nothing has failed.
                    if matches!(crate::node::cluster_binding(state), Ok(None))
                        && !state.monitor_cache.snapshot().await.contains_key(&node_id)
                    {
                        return;
                    }
                    state
                        .monitor_cache
                        .mark_down(node_id, format!("topology fetch failed: {e}"))
                        .await;
                }
            }
        } else {
            state
                .monitor_cache
                .mark_down(node_id, "server client construction failed")
                .await;
        }
    }
}

pub(crate) fn strip_scheme(s: String) -> String {
    if let Some(stripped) = s.strip_prefix("http://").or_else(|| s.strip_prefix("https://")) {
        stripped.to_string()
    } else {
        s
    }
}

pub(crate) fn remap_zero_host(addr: &str) -> String {
    addr.strip_prefix("0.0.0.0:")
        .map_or_else(|| addr.to_string(), |port| format!("127.0.0.1:{port}"))
}

/// Build a [`HardwareClient`] pinned to group 0 by finding nodes in the
/// monitor cache that host store 0's crowdb-rpc listener. All group-0 hosting
/// nodes' mgmt API URLs are passed as topology-discovery seeds so that
/// when the current leader is down (e.g. a test stopped it), the client
/// can contact another seed's `/topology` endpoint to discover the new
/// leader instead of failing with "no seeds configured".
/// Returns `None` when no group-0 endpoint is known (e.g. cluster not
/// yet initialized).
pub(crate) async fn build_hardware_client(
    state: &AppState,
) -> Option<crowdb_paxos_kv_client::HardwareClient> {
    let binding = crate::node::cluster_binding(state).ok()??;
    let kv = state.kv_client().await;
    kv.set_mgmt_seeds(binding.management_seeds);
    // Admitted remote services have no PID in this console's namespace.
    // A persisted binding supplies discovery before any browser warms the
    // process/topology observation cache, including after a web restart.
    Some(crowdb_paxos_kv_client::HardwareClient::from_shared(kv))
}

/// Check whether group-0 (store 0) is available for a sysdata read.
///
/// Only the monitor cache is consulted: group-0 may be hosted remotely and
/// its process is not owned by this console.
pub(crate) async fn group0_available(state: &AppState) -> bool {
    state.monitor_cache.resolve_store(0).await.is_some()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crowdb_console_shared::cluster::NodeStore;
    use crowdb_console_shared::monitor::NodeRecord;
    use std::collections::BTreeMap;

    async fn seed_cached_group0(state: &AppState) {
        let mut stores = BTreeMap::new();
        stores.insert(
            0,
            NodeStore {
                node_id: 7,
                store_id: 0,
                listen_addr: Some("127.0.0.1:10136".into()),
                groups: Vec::new(),
            },
        );
        state
            .monitor_cache
            .set_node_report(
                7,
                NodeRecord {
                    health: NodeHealth::Up,
                    last_seen_ms: 1,
                    stores,
                    last_error: None,
                    recovering: false,
                },
            )
            .await;
    }

    #[tokio::test]
    async fn production_group0_availability_does_not_require_local_pid() {
        let state = AppState::default();
        seed_cached_group0(&state).await;

        assert!(group0_available(&state).await);
    }
}

// ── Metrics proxy (R11) ───────────────────────────────────────────────

#[derive(Debug, Deserialize)]
pub(crate) struct MetricsQuery {
    /// Metric name prefix filter (e.g. `s.1.g.2.`). Default empty = all.
    #[serde(default)]
    prefix: Option<String>,
}

impl MetricsQuery {
    fn prefix(&self) -> &str {
        self.prefix.as_deref().unwrap_or("")
    }
}

/// `GET /api/nodes/:id/metrics` — proxy to the node's `GET /metrics`.
///
/// # Errors
/// Returns `502` if the node has no deployed server or the upstream
/// `/metrics` fetch fails.
pub(crate) async fn http_node_metrics(
    State(state): State<AppState>,
    Path(node_id): Path<u64>,
    Query(q): Query<MetricsQuery>,
) -> Result<Json<MetricsResponse>, (StatusCode, Json<ErrorBody>)> {
    let url = mgmt_url_for_node(&state, node_id)?;
    let client = build_server_client(url)?;
    let resp = client
        .metrics(q.prefix())
        .await
        .map_err(|e| err_502(format!("metrics fetch from node {node_id}: {e}")))?;
    Ok(Json(resp))
}

/// `GET /api/stores/:sid/groups/:gid/metrics` — proxy to the leader
/// node's `GET /metrics` with prefix `s.{sid}.g.{gid}.`.
///
/// # Errors
/// Returns `404` if the group has no healthy leader; `502` if the
/// upstream `/metrics` fetch fails.
pub(crate) async fn http_group_metrics(
    State(state): State<AppState>,
    Path((sid, gid)): Path<(u64, u64)>,
    Query(q): Query<MetricsQuery>,
) -> Result<Json<MetricsResponse>, (StatusCode, Json<ErrorBody>)> {
    crate::physical::observation::refresh(&state).await;
    let (_rid, node_id) = state.monitor_cache.leader_for(sid, gid).await.ok_or_else(|| {
        (
            StatusCode::NOT_FOUND,
            Json(ErrorBody {
                error: format!("group {gid} in store {sid} has no healthy leader"),
            }),
        )
    })?;
    let url = mgmt_url_for_node(&state, node_id)?;
    let client = build_server_client(url)?;
    let prefix = if q.prefix().is_empty() {
        format!("s.{sid}.g.{gid}.")
    } else {
        format!("s.{sid}.g.{gid}.{}", q.prefix())
    };
    let resp = client
        .metrics(&prefix)
        .await
        .map_err(|e| err_502(format!("metrics fetch from leader {node_id}: {e}")))?;
    Ok(Json(resp))
}

/// `GET /api/stores/:sid/metrics` — aggregate metrics across all groups
/// in the store. Fetches from each group's leader node with prefix
/// `s.{sid}.` and merges the results.
///
/// # Errors
/// Returns `404` if the store has no groups. Individual node fetch
/// failures are silently skipped (partial results returned).
pub(crate) async fn http_store_metrics(
    State(state): State<AppState>,
    Path(sid): Path<u64>,
    Query(q): Query<MetricsQuery>,
) -> Result<Json<MetricsResponse>, (StatusCode, Json<ErrorBody>)> {
    crate::physical::observation::refresh(&state).await;
    let group_ids: Vec<u64> = {
        let snap = state.monitor_cache.snapshot().await;
        snap.values()
            .filter_map(|rec| {
                rec.stores
                    .get(&sid)
                    .map(|ns| ns.groups.iter().map(|g| g.group_id).collect::<Vec<_>>())
            })
            .flatten()
            .collect()
    };
    if group_ids.is_empty() {
        return Err((
            StatusCode::NOT_FOUND,
            Json(ErrorBody {
                error: format!("store {sid} not found or has no groups"),
            }),
        ));
    }

    let store_prefix = if q.prefix().is_empty() {
        format!("s.{sid}.")
    } else {
        format!("s.{sid}.{}", q.prefix())
    };

    let mut seen_nodes: HashSet<NodeId> = HashSet::new();
    let mut merged: Vec<crowdb_console_shared::MetricPointView> = Vec::new();
    let mut window_secs = 5.0_f64;
    let mut timestamp = String::new();

    for gid in &group_ids {
        let Some((_rid, node_id)) = state.monitor_cache.leader_for(sid, *gid).await else {
            continue;
        };
        if !seen_nodes.insert(node_id) {
            continue;
        }
        let Ok(url) = mgmt_url_for_node(&state, node_id) else {
            continue;
        };
        let Ok(client) = build_server_client(url) else {
            continue;
        };
        if let Ok(resp) = client.metrics(&store_prefix).await {
            window_secs = resp.window_secs;
            if timestamp.is_empty() {
                timestamp = resp.timestamp;
            }
            merged.extend(resp.metrics);
        }
    }

    Ok(Json(MetricsResponse {
        window_secs,
        timestamp,
        metrics: merged,
    }))
}
