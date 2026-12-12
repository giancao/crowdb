// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! Store management endpoints: list, get, add, remove.

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use axum::extract::{Path, State};
use axum::http::{HeaderMap, StatusCode};
use axum::Json;
use tracing::{debug, info};

use crowdb_paxos_kv::cluster::paxos_kv_server::PaxosKvServer;
use crowdb_paxos_kv::cluster::px_kv_store::PxKvStore;
use crowdb_protocol::mgmt::{AddStoreRequest, StoreDetail, StoreListResponse, StoreSummary};

use super::{err_json, ErrorResponse, RegistryArc};

#[utoipa::path(
        get,
        path = "/stores",
        tag = "management",
        responses((status = 200, description = "Stores in this server", body = StoreListResponse))
    )]
pub(super) async fn list_stores(State(state): State<RegistryArc>) -> Json<StoreListResponse> {
    let stores: Vec<StoreSummary> = state
        .stores_snapshot()
        .iter()
        .map(|(store_id, store)| StoreSummary {
            store_id: *store_id,
            listen_addr: store.listen_addr().map(|a| a.to_string()),
            group_count: store.group_count(),
        })
        .collect();
    Json(StoreListResponse { stores })
}

#[utoipa::path(
        get,
        path = "/stores/{sid}",
        tag = "management",
        params(("sid" = u64, Path, description = "Store id")),
        responses(
            (status = 200, description = "Store detail", body = StoreDetail),
            (status = 404, description = "Store not found", body = ErrorResponse)
        )
    )]
pub(super) async fn get_store(
    State(state): State<RegistryArc>,
    Path(sid): Path<u64>,
) -> Result<Json<StoreDetail>, (StatusCode, Json<ErrorResponse>)> {
    let store = state
        .get_store(sid)
        .ok_or_else(|| err_json(StatusCode::NOT_FOUND, format!("store {sid} not found")))?;

    let groups = store.group_summaries();
    let group_list: Vec<crowdb_protocol::mgmt::GroupSummary> = groups
        .into_iter()
        .map(
            |(group_id, local_replica_id, leader_id, remote_count)| crowdb_protocol::mgmt::GroupSummary {
                group_id,
                local_replica_id,
                leader_id,
                remote_count,
            },
        )
        .collect();

    Ok(Json(StoreDetail {
        store_id: sid,
        listen_addr: store.listen_addr().map(|a| a.to_string()),
        groups: group_list,
    }))
}

#[utoipa::path(
        post,
        path = "/stores",
        tag = "management",
        request_body = AddStoreRequest,
        responses(
            (status = 201, description = "Store created", body = StoreSummary),
            (status = 400, description = "Invalid request", body = ErrorResponse),
            (status = 409, description = "Store already exists", body = ErrorResponse),
            (status = 500, description = "Store failed to start", body = ErrorResponse)
        )
    )]
pub(super) async fn add_store(
    State(state): State<RegistryArc>,
    Json(req): Json<AddStoreRequest>,
) -> Result<(StatusCode, Json<StoreSummary>), (StatusCode, Json<ErrorResponse>)> {
    let _system_execution = if req.store_id == 0 {
        Some(super::system_bootstrap::begin(&state)?)
    } else {
        None
    };
    if req.store_id == 0
        && (super::system_bootstrap::has_owner(&state).await?
            || super::system_bootstrap::system_cleanup_pending(&state.config.config_root)
                .await
                .map_err(|error| err_json(StatusCode::INTERNAL_SERVER_ERROR, error.to_string()))?)
    {
        return Err(err_json(
            StatusCode::CONFLICT,
            "reserved system store must use identified system initialization",
        ));
    }
    if state.contains_store(req.store_id) {
        return Err(err_json(
            StatusCode::CONFLICT,
            format!("store {} already exists", req.store_id),
        ));
    }

    // Port priority: explicit request > port pool (node.rpc_ports) > persisted
    // config file > OS-assigned (0). Delegated to `resolve_store_port` so
    // `/system/init` and `POST /stores` stay consistent.
    let port = super::resolve_store_port(&state, req.port, req.store_id).await;
    let addr: SocketAddr = format!("0.0.0.0:{port}")
        .parse()
        .map_err(|e| err_json(StatusCode::BAD_REQUEST, format!("invalid address: {e}")))?;

    debug!(
        s = req.store_id,
        bind_addr = %addr,
        "creating PxKvStore via management API"
    );
    let mut store = PxKvStore::new(req.store_id, addr);
    store.rpc_workers = state.rpc_workers;
    if let Some(ref mr) = state.metrics_registry {
        store.set_metrics_registry(Arc::clone(mr));
    }
    store.cluster_id.clone_from(&state.config.node.cluster_id);
    store.set_scan_byte_budget(state.config.server.scan_byte_budget);
    store.set_peer_pool_size(state.config.server.peer_pool_size);
    store.set_enable_nagle(state.config.server.enable_nagle);
    store.set_quickack(state.config.server.quickack);
    store.set_event_write(state.config.server.event_write);
    store.set_send_queue_capacity(state.config.server.send_queue_capacity);
    store.set_snapshot_source_config(
        state.config.server.snapshot_chunk_bytes,
        state.config.server.snapshot_source_sessions,
        state.config.server.snapshot_session_lease_ms,
    );
    let store = Arc::new(store);

    if let Err(e) = store.start().await {
        return Err(err_json(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("failed to start store server: {e}"),
        ));
    }
    store.wire_rpc_transport();

    info!(
        s = req.store_id,
        listen_addr = ?store.listen_addr(),
        "PxKvStore added and started via management API"
    );

    let summary = StoreSummary {
        store_id: req.store_id,
        listen_addr: store.listen_addr().map(|a| a.to_string()),
        group_count: 0,
    };

    state.add_store(req.store_id, &store);
    Ok((StatusCode::CREATED, Json(summary)))
}

#[utoipa::path(
        delete,
        path = "/stores/{sid}",
        tag = "management",
        params(("sid" = u64, Path, description = "Store id")),
        responses(
            (status = 200, description = "Store removed"),
            (status = 404, description = "Store not found", body = ErrorResponse),
            (status = 409, description = "The request names the store as empty and it holds a group", body = ErrorResponse),
            (status = 503, description = "Removal is waiting for accepted work or resource release", body = ErrorResponse)
        )
    )]
pub(super) async fn remove_store(
    State(state): State<RegistryArc>,
    Path(sid): Path<u64>,
    headers: HeaderMap,
) -> Result<StatusCode, (StatusCode, Json<ErrorResponse>)> {
    let execution = super::system_bootstrap::begin(&state)?;
    // A caller that gives back a store it created names it as empty: what
    // another caller put in the store meanwhile stays. The node directory
    // is held from here on, so no group comes to the store after the check.
    if headers.contains_key(crowdb_protocol::mgmt::EMPTY_STORE_CONDITION) {
        let groups = state
            .get_store(sid)
            .map(|store| store.group_ids())
            .unwrap_or_default();
        let damaged = state.damaged_in_store(sid).len();
        if !groups.is_empty() || damaged > 0 {
            return Err(err_json(
                StatusCode::CONFLICT,
                format!("store {sid} is not empty: it holds groups {groups:?} and {damaged} damaged; nothing is removed"),
            ));
        }
    }
    let timeout = Duration::from_millis(state.config.server.shutdown_timeout_ms);
    let removal = prepare_store_removal(&state, sid).await?;
    super::runtime_shutdown::finish_removal(timeout, format!("remove store {sid}"), async move {
        let _execution = execution;
        removal.await?;
        Ok(StatusCode::OK)
    })
    .await
}

pub(super) async fn prepare_store_removal(
    state: &RegistryArc,
    sid: u64,
) -> Result<
    impl std::future::Future<Output = Result<(), super::system_bootstrap::ManagementError>> + Send + 'static,
    super::system_bootstrap::ManagementError,
> {
    info!(s = sid, "removing PxKvStore via management API");
    let store = state
        .get_store(sid)
        .ok_or_else(|| err_json(StatusCode::NOT_FOUND, format!("store {sid} not found")))?;
    let groups = store.group_ids();
    let mut membership = Vec::with_capacity(groups.len());
    for &gid in &groups {
        membership.push(store.membership_guard(gid).lock_owned().await);
    }
    let timeout = Duration::from_millis(state.config.server.shutdown_timeout_ms);
    let report = store.shutdown(timeout).await;
    if !report.is_clean() {
        for err in &report.errors {
            tracing::error!(s = sid, "{err}");
        }
    }

    if store.has_runtime_engine() && !report.is_clean() {
        return Err(err_json(
            StatusCode::SERVICE_UNAVAILABLE,
            format!(
                "runtime store retained; shutdown incomplete: {}",
                report.errors.join("; ")
            ),
        ));
    }

    let state = state.clone();
    Ok(async move {
        let _membership = membership;
        let mut closing = Vec::with_capacity(groups.len());
        store.for_each_group(|group| {
            if let Some(close) = super::runtime_shutdown::tree_close(group) {
                closing.push(close);
            }
        });
        for gid in groups {
            store.remove_group(gid);
        }
        for close in closing {
            super::runtime_shutdown::wait_tree_close(Some(close)).await?;
        }
        remove_store_files(&state, sid).await?;
        let _ = state.remove_store(sid);
        info!(
            s = sid,
            error_count = report.errors.len(),
            "PxKvStore removed via management API"
        );
        Ok(())
    })
}

pub(super) async fn remove_store_files(
    state: &RegistryArc,
    sid: u64,
) -> Result<(), super::system_bootstrap::ManagementError> {
    // The store's entry goes first, as a group's does in `remove_group`: a
    // crash after it leaves directories without entries, which the next
    // restore deletes.
    let node_config_store =
        crowdb_paxos_kv::cluster::node_config::NodeConfigStore::new(&state.config.config_root);
    node_config_store.remove_store(sid).await.map_err(|error| {
        err_json(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("failed to update node config: {error}"),
        )
    })?;

    let engine_store_dir = state.config.data_root.join(format!("store{sid}"));
    if let Err(e) = tokio::fs::remove_dir_all(&engine_store_dir).await {
        if e.kind() != std::io::ErrorKind::NotFound {
            return Err(err_json(
                StatusCode::INTERNAL_SERVER_ERROR,
                format!("failed to delete engine store dir: {e}"),
            ));
        }
    }

    // Delete the WAL store dir (cascades all group subdirs). It goes last:
    // a journal directory is what a restore finds a leftover by.
    let wal_store_dir = crate::recovery::startup::store_wal_root(&state.config.wal_root, sid);
    let removed = if let crowdb_paxos_kv::wal::IoBackend::LocalHost(host) = state.wal_backend.as_ref() {
        host.groups().and_then(|groups| {
            groups
                .into_iter()
                .filter(|(s, _)| *s == sid)
                .try_for_each(|(_, g)| host.remove_group(sid, g))
        })
    } else {
        state.wal_backend.remove_dir_all(&wal_store_dir).await
    };
    if let Err(e) = removed {
        if e.kind() != std::io::ErrorKind::NotFound {
            return Err(err_json(
                StatusCode::INTERNAL_SERVER_ERROR,
                format!("failed to delete WAL store dir: {e}"),
            ));
        }
    }
    Ok(())
}
