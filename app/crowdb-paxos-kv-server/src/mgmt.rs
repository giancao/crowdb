// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! Management API module root — router, `OpenAPI` spec, shared helpers.
//!
//! Handler functions are split by subject into submodules:
//! - [`store_ops`] — store management endpoints
//! - [`group_ops`] — group management endpoints
//! - [`replica_ops`] — replica management endpoints
//! - [`system_init`] — system initialization + health-check endpoints
//! - [`topology`] — topology export + metrics endpoints

mod discovery;
pub(crate) mod group_creation;
mod group_ops;
mod local_roots;
pub mod operation_registry;
mod replica_ops;
mod runtime_shutdown;
mod store_ops;
mod system_bootstrap;
pub use system_bootstrap::system_cleanup_pending;
mod system_init;
mod system_join;
mod system_store;
mod topology;

use axum::routing::{get, post};
use axum::{Json, Router};
use serde::Serialize;
use utoipa::{OpenApi, ToSchema};

use crowdb_paxos_kv::cluster::node_config::NodeConfigStore;
use crowdb_paxos_kv::cluster::status::{GroupStatus, RemoteStatus, ReplicaStatus, StoreStatus};
use crowdb_protocol::mgmt::{
    AddGroupRequest, AddStoreRequest, GroupSummary, HealthResponse, MetricField, MetricPoint,
    MetricsResponse, RemoteListResponse, RemoteReplicaInfo, StepDownRequest, StepDownResult, StoreDetail,
    StoreListResponse, StoreSummary, SystemInitRequest, SystemInitResponse, TopologyResponse, WipeResult,
};

use self::operation_registry::OperationTarget;

pub(crate) type RegistryArc = self::operation_registry::AppState;

// ── Server-local JSON types (no external caller) ────────────────

#[derive(ToSchema, Serialize)]
pub(super) struct ErrorResponse {
    error: String,
}

pub(super) fn err_json(
    status: axum::http::StatusCode,
    msg: impl Into<String>,
) -> (axum::http::StatusCode, Json<ErrorResponse>) {
    (status, Json(ErrorResponse { error: msg.into() }))
}

/// Resolve the listen port for a new store using the shared priority:
/// explicit port > port pool (`node.rpc_ports`) > persisted config > OS-assigned (0).
/// Centralized so `/system/init` and `POST /stores` stay consistent — if
/// store 0 used `0.0.0.0:0` while the port pool still held a port, the OS
/// could assign the pool port to store 0, causing a later `add_store` to
/// collide with it.
pub(crate) async fn resolve_store_port(state: &RegistryArc, explicit: Option<u16>, store_id: u64) -> u16 {
    if let Some(p) = explicit.filter(|&p| p > 0) {
        return p;
    }
    if let Some(p) = state.next_port() {
        return p;
    }
    let Some(port) = persisted_port_for_store(&state.config.config_root, store_id).await else {
        return 0;
    };

    // A reset test can leave an old node-config entry behind while another
    // local store is already using that listener. Reuse persisted ports only
    // when they are currently available; otherwise let the OS choose a fresh
    // listener instead of failing the new store with EADDRINUSE.
    if std::net::TcpListener::bind(("127.0.0.1", port)).is_ok() {
        port
    } else {
        0
    }
}

/// Resolve the persisted listen port for `store_id` from the group entries
/// of `node-config.json`. Returns `None` if the store has no entry or no
/// local member endpoint names a port.
///
/// Priority: explicit port > persisted config port > OS-assigned (port 0).
pub async fn persisted_port_for_store(config_root: &std::path::Path, store_id: u64) -> Option<u16> {
    let config = NodeConfigStore::new(config_root).load().await.ok()?;
    config.store(store_id)?.groups.iter().find_map(|group| {
        let local = group.members.iter().find(|m| m.replica_id == group.replica_id)?;
        local
            .endpoint
            .rsplit_once(':')?
            .1
            .parse::<u16>()
            .ok()
            .filter(|p| *p != 0)
    })
}

// ── Router ────────────────────────────────────────────────

pub fn router(state: RegistryArc) -> Router {
    Router::new()
        .route("/health", get(system_init::health_check))
        .route(
            "/system/install-evidence",
            get(system_bootstrap::install_evidence),
        )
        .route("/system/init", post(system_init::system_init))
        .route("/system/join", post(system_join::join))
        .route("/system/prepare", post(system_bootstrap::prepare))
        .route("/system/cleanup", post(system_bootstrap::cleanup))
        .route("/system/group0-discovery", post(discovery::update))
        .route("/stores", get(store_ops::list_stores).post(store_ops::add_store))
        .route(
            "/stores/:sid",
            get(store_ops::get_store).delete(store_ops::remove_store),
        )
        .route(
            "/stores/:sid/groups",
            get(group_ops::list_groups).post(group_ops::add_group),
        )
        .route(
            "/stores/:sid/groups/:gid",
            axum::routing::delete(group_ops::remove_group),
        )
        .route(
            "/stores/:sid/groups/:gid/remotes",
            get(replica_ops::list_remote_replicas).post(replica_ops::add_remote_replicas),
        )
        .route(
            "/stores/:sid/groups/:gid/remotes/batch",
            post(replica_ops::batch_add_remote_replicas),
        )
        .route(
            "/stores/:sid/groups/:gid/remotes/:rid",
            axum::routing::delete(replica_ops::remove_remote_replica),
        )
        .route(
            "/stores/:sid/groups/:gid/replicas/:rid/roots",
            get(local_roots::list),
        )
        .route(
            "/stores/:sid/groups/:gid/replicas/:rid/roots/:sequence/check",
            get(local_roots::check),
        )
        .route(
            "/stores/:sid/groups/:gid/replicas/:rid/roots/:sequence/latest",
            post(local_roots::select),
        )
        .route("/stores/:sid/groups/:gid/step-down", post(group_ops::step_down))
        .route(
            "/stores/:sid/groups/:gid/join",
            post(group_ops::join_group_via_snapshot),
        )
        .route("/stores/:sid/groups/:gid/flush", post(group_ops::flush_group))
        .route(
            "/stores/:sid/groups/:gid/decide-through",
            post(group_ops::decide_through),
        )
        .route(
            "/stores/:sid/groups/:gid/wipe-user-data",
            post(group_ops::wipe_user_data),
        )
        .route("/stores/:sid/groups/:gid/ready", get(group_ops::group_readiness))
        .route("/stores/:sid/groups/:gid/creation", get(group_creation::status))
        .route("/operations/:id", get(group_ops::get_operation))
        .route("/topology", get(topology::export_topology))
        .route("/top", get(topology::export_topology))
        .route("/metrics", get(topology::metrics))
        .route("/openapi.json", get(openapi_spec))
        .with_state(state)
}

// ── OpenAPI ────────────────────────────────────────────────

#[derive(OpenApi)]
#[openapi(
    paths(
        system_init::health_check,
        store_ops::list_stores,
        store_ops::get_store,
        store_ops::add_store,
        store_ops::remove_store,
        group_ops::list_groups,
        group_ops::add_group,
        group_ops::remove_group,
        group_ops::join_group_via_snapshot,
        group_ops::flush_group,
        local_roots::list,
        local_roots::check,
        local_roots::select,
        group_ops::decide_through,
        group_ops::wipe_user_data,
        group_ops::step_down,
        group_ops::group_readiness,
        group_ops::get_operation,
        replica_ops::list_remote_replicas,
        replica_ops::add_remote_replicas,
        replica_ops::remove_remote_replica,
        replica_ops::batch_add_remote_replicas,
        system_init::system_init,
        discovery::update,
        topology::export_topology,
        topology::metrics
    ),
    components(
        schemas(
            HealthResponse,
            StoreStatus,
            GroupStatus,
            ReplicaStatus,
            RemoteStatus,
            StoreListResponse,
            StoreSummary,
            StoreDetail,
            GroupSummary,
            SystemInitRequest,
            SystemInitResponse,
            AddStoreRequest,
            AddGroupRequest,
            crowdb_protocol::mgmt::JoinGroupRequest,
            crowdb_protocol::mgmt::JoinGroupResult,
            crowdb_protocol::mgmt::JoinStart,
            RemoteReplicaInfo,
            RemoteListResponse,
            TopologyResponse,
            StepDownRequest,
            StepDownResult,
            crowdb_protocol::mgmt::FlushRequest,
            crowdb_protocol::mgmt::FlushResult,
            crowdb_protocol::mgmt::LocalRootInfo,
            WipeResult,
            group_ops::ReadinessResponse,
            group_ops::OperationResponse,
            OperationTarget,
            group_ops::AsyncOperationResponse,
            ErrorResponse,
            MetricsResponse,
            MetricPoint,
            MetricField
        )
    ),
    tags((name = "management", description = "CrowDB management API"))
)]
pub(crate) struct ApiDoc;

/// Serialize the `OpenAPI` document to JSON.
///
/// # Panics
///
/// Panics if the `OpenAPI` document cannot be serialized to JSON (should never happen with valid utoipa annotations).
#[must_use]
pub fn openapi_json() -> serde_json::Value {
    serde_json::to_value(ApiDoc::openapi()).expect("OpenAPI document should serialize")
}

async fn openapi_spec() -> Json<serde_json::Value> {
    Json(openapi_json())
}
