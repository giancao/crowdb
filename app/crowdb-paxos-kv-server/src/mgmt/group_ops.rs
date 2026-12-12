// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! Group management endpoints: list, add, remove, join, flush, step-down,
//! readiness, and async operation polling.

use axum::extract::{Path, Query, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::IntoResponse;
use axum::Json;
use serde::{Deserialize, Serialize};
use std::time::Duration;
use tracing::{debug, info, info_span, Instrument};
use utoipa::ToSchema;

use crowdb_paxos_kv::cluster::group::DecideThrough;
use crowdb_paxos_kv::cluster::group_election::LeaderElection;
use crowdb_paxos_kv::cluster::local_replica::PxLocalReplicaRole;
use crowdb_paxos_kv::cluster::paxos_kv_server::PaxosKvServer;
use crowdb_paxos_kv::paxos::membership_epoch_floor;
use crowdb_protocol::mgmt::{
    AddGroupInitialRole, AddGroupRequest, DecideThroughRequest, DecideThroughResult, FlushRequest,
    FlushResult, GroupSummary, JoinGroupRequest, JoinGroupResult, JoinStart, StepDownRequest, StepDownResult,
};

use super::{err_json, ErrorResponse, RegistryArc};
use crate::mgmt::operation_registry::{Operation, OperationKind, OperationStatus, OperationTarget};

/// Query parameter for backward-compatible synchronous mode.
#[derive(Debug, Deserialize)]
pub(super) struct SyncQuery {
    #[serde(default)]
    sync: Option<bool>,
}

impl SyncQuery {
    fn is_sync(&self) -> bool {
        self.sync.unwrap_or(false)
    }
}

/// Response for `GET /stores/:sid/groups/:gid/ready`.
#[derive(Serialize, ToSchema)]
pub(super) struct ReadinessResponse {
    pub ready: bool,
    pub leader_id: u64,
    pub term: u64,
    pub voting_replicas: u32,
    pub reachable_replicas: u32,
    pub max_applied_slot: u64,
    pub min_applied_slot: u64,
    pub lag: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
}

/// Response for `GET /operations/:id`.
#[derive(Serialize, ToSchema)]
pub(super) struct OperationResponse {
    pub id: u64,
    pub kind: String,
    pub status: String,
    pub target: OperationTarget,
    pub started_at_ms: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub completed_at_ms: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

impl From<Operation> for OperationResponse {
    fn from(op: Operation) -> Self {
        Self {
            id: op.id,
            kind: op.kind.as_str().to_string(),
            status: op.status.as_str().to_string(),
            target: op.target,
            started_at_ms: op.started_at_ms,
            completed_at_ms: op.completed_at_ms,
            error: op.error,
        }
    }
}

/// Response for async operations that return an operation ID.
#[derive(Serialize, ToSchema)]
pub(super) struct AsyncOperationResponse {
    pub operation_id: u64,
    pub status: String,
}

/// Spawn a background task that polls group readiness until a new leader
/// appears, then marks the operation as completed or failed.
fn spawn_leader_wait(
    state: RegistryArc,
    operation_id: u64,
    store_id: u64,
    group_id: u64,
    timeout: std::time::Duration,
) {
    state
        .operations
        .update_status(operation_id, OperationStatus::Running, None);

    tokio::spawn(
        async move {
            let deadline = tokio::time::Instant::now() + timeout;
            loop {
                if tokio::time::Instant::now() >= deadline {
                    state.operations.update_status(
                        operation_id,
                        OperationStatus::Failed,
                        Some("timed out waiting for new leader".to_string()),
                    );
                    return;
                }

                let Some(store) = state.get_store(store_id) else {
                    state.operations.update_status(
                        operation_id,
                        OperationStatus::Failed,
                        Some("store disappeared during operation".to_string()),
                    );
                    return;
                };
                let Some(group) = store.get_group(group_id) else {
                    state.operations.update_status(
                        operation_id,
                        OperationStatus::Failed,
                        Some("group disappeared during operation".to_string()),
                    );
                    return;
                };

                if group.leader_id() != 0 {
                    state
                        .operations
                        .update_status(operation_id, OperationStatus::Completed, None);
                    info!(
                        operation_id,
                        leader = group.leader_id(),
                        "async leader-wait operation completed"
                    );
                    return;
                }

                tokio::time::sleep(std::time::Duration::from_millis(200)).await;
            }
        }
        .instrument(info_span!("leader_wait", s = store_id, g = group_id)),
    );
}

#[utoipa::path(
        get,
        path = "/stores/{sid}/groups",
        tag = "management",
        params(("sid" = u64, Path, description = "Store id")),
        responses(
            (status = 200, description = "Groups in the store", body = Vec<GroupSummary>),
            (status = 404, description = "Store not found", body = ErrorResponse)
        )
    )]
pub(super) async fn list_groups(
    State(state): State<RegistryArc>,
    Path(sid): Path<u64>,
) -> Result<Json<Vec<GroupSummary>>, (StatusCode, Json<ErrorResponse>)> {
    let store = state
        .get_store(sid)
        .ok_or_else(|| err_json(StatusCode::NOT_FOUND, format!("store {sid} not found")))?;

    let groups: Vec<GroupSummary> = store
        .group_summaries()
        .into_iter()
        .map(
            |(group_id, local_replica_id, leader_id, remote_count)| GroupSummary {
                group_id,
                local_replica_id,
                leader_id,
                remote_count,
            },
        )
        .collect();

    Ok(Json(groups))
}

#[utoipa::path(
        post,
        path = "/stores/{sid}/groups",
        tag = "management",
        params(("sid" = u64, Path, description = "Store id")),
        request_body = AddGroupRequest,
        responses(
            (status = 201, description = "Group created"),
            (status = 404, description = "Store not found", body = ErrorResponse),
            (status = 409, description = "Group already exists", body = ErrorResponse)
        )
    )]
pub(super) async fn add_group(
    State(state): State<RegistryArc>,
    Path(sid): Path<u64>,
    Json(req): Json<AddGroupRequest>,
) -> Result<StatusCode, (StatusCode, Json<ErrorResponse>)> {
    // Reuse the existing node-local initialization exclusion for ordinary
    // creation too; duplicate runners may submit the same sealed operation.
    super::system_bootstrap::begin(&state)?
        .run(add_group_owned(state, sid, req))
        .await
}

async fn add_group_owned(
    state: RegistryArc,
    sid: u64,
    req: AddGroupRequest,
) -> Result<StatusCode, (StatusCode, Json<ErrorResponse>)> {
    if sid == 0 && req.group_id == 0 && super::system_bootstrap::has_owner(&state).await? {
        return Err(err_json(
            StatusCode::CONFLICT,
            "reserved system group must use identified system initialization",
        ));
    }
    let store = state
        .get_store(sid)
        .ok_or_else(|| err_json(StatusCode::NOT_FOUND, format!("store {sid} not found")))?;

    super::group_creation::accept(&state, sid, &req).await?;
    if store.get_group(req.group_id).is_some() {
        return Err(err_json(
            StatusCode::CONFLICT,
            format!("group {} already exists in store {sid}", req.group_id),
        ));
    }

    debug!(
        s = sid,
        g = req.group_id,
        replica = req.replica_id,
        "creating PxGroup with local replica via management API"
    );
    let initial_role = match req.initial_role.unwrap_or(AddGroupInitialRole::Leader) {
        AddGroupInitialRole::Leader => PxLocalReplicaRole::Leader,
        AddGroupInitialRole::Follower => PxLocalReplicaRole::Follower,
    };
    let group = crate::recovery::startup::create_group_with_wal_on_runtime(
        sid,
        req.group_id,
        req.replica_id,
        initial_role,
        &state.config,
        state.wal_backend.clone(),
        state.crowtree_store_kind,
        state.tree_runtime.clone(),
    )
    .await
    .map_err(|e| {
        err_json(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!(
                "failed to create WAL-backed group {} in store {sid}: {e}",
                req.group_id
            ),
        )
    })?;
    let group = group;
    // Defer the election driver when the caller is about to wire remotes
    // (multi-replica restore / creation). Avoids a `quorum == 1` self-election
    // running `bulk_phase1` / `repair_once` against only itself, which can
    // erase committed data. The driver is started by
    // the subsequent `add_remote_replicas` rebuild.
    let start_election = req.start_election.unwrap_or(true);
    if start_election && group.quorum() == 1 {
        let current_term = group.local_replica().current_term_snapshot();
        // A replica that has not voted in its membership epoch yet.
        if current_term == membership_epoch_floor(group.membership_epoch())
            && group.local_replica().become_candidate(current_term + 1)
        {
            group.local_replica().persist_current_vote().await.map_err(|e| {
                err_json(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    format!("failed to persist the leader's vote: {e}"),
                )
            })?;
            group.local_replica().become_leader();
        }
        group.stamp_proposing_term(group.local_replica().current_term_snapshot());
    }
    if start_election {
        store.add_group(group);
    } else if group.quorum() > 1 {
        // Remotes were restored from the persisted config file, so the
        // group already has the correct quorum. Start the election driver
        // now — the quorum=1 deferral does not apply.
        info!(
            s = sid,
            g = req.group_id,
            quorum = group.quorum(),
            "starting election driver for group with persisted config remotes"
        );
        store.add_group(group);
    } else {
        store.add_group_without_election(group);
    }

    // Persist the group config to node-config.json so the replica_id
    // and membership survive a restart. Without this, single-replica
    // groups (no remote-replica trigger) would have no node-config.json
    // entry, and restore would fall back to the node.replica default.
    if let Some(g) = store.get_group(req.group_id) {
        g.persist_config().await;
    }

    info!(
        s = sid,
        g = req.group_id,
        replica = req.replica_id,
        start_election,
        "PxGroup added via management API"
    );
    Ok(StatusCode::CREATED)
}

/// `POST /stores/{sid}/groups/{gid}/join` — new-member snapshot join
///: create this
/// store's local replica for `gid` and bootstrap its state by pulling a
/// snapshot from `peer_endpoint` instead of replaying full Paxos history.
///
/// The local replica is created non-voting, in the membership epoch of the
/// member it joined from and under the request's
/// `membership_boundary_slot`; all three are persisted before the group is
/// published. The group is added **without** wiring any remotes and
/// **without** starting its drivers — this replica is not yet part of the
/// group's topology on either side. The caller's follow-up steps:
/// 1. `POST.../remotes` on **each existing member** to add this replica
///    as their remote with `voting: false`, and on **this** store to wire
///    the existing members (`voting: true`). Neither request carries a
///    membership epoch: the epoch does not change, and this replica
///    catches up in it without counting in any quorum.
/// 2. Once caught up, install the next membership epoch: on each existing
///    member with this replica as `voting: true`, and on this store with
///    this replica's own entry as `voting: true`, which is what makes the
///    local replica a voter.
#[utoipa::path(
        post,
        path = "/stores/{sid}/groups/{gid}/join",
        tag = "management",
        params(
            ("sid" = u64, Path, description = "Store id"),
            ("gid" = u64, Path, description = "Group id")
        ),
        request_body = JoinGroupRequest,
        responses(
            (status = 201, description = "Group created and snapshot import succeeded", body = JoinGroupResult),
            (status = 404, description = "Store not found", body = ErrorResponse),
            (status = 409, description = "Group already exists", body = ErrorResponse),
            (status = 502, description = "Snapshot pull from peer_endpoint failed", body = ErrorResponse)
        )
    )]
pub(super) async fn join_group_via_snapshot(
    State(state): State<RegistryArc>,
    Path((sid, gid)): Path<(u64, u64)>,
    Json(req): Json<JoinGroupRequest>,
) -> Result<(StatusCode, Json<JoinGroupResult>), (StatusCode, Json<ErrorResponse>)> {
    super::system_bootstrap::begin(&state)?
        .run(async move {
            if sid == 0 && gid == 0 && super::system_bootstrap::has_owner(&state).await? {
                return Err(err_json(
                    StatusCode::CONFLICT,
                    "reserved system group must use identified system join",
                ));
            }
            join_snapshot(State(state), Path((sid, gid)), Json(req)).await
        })
        .await
}

pub(super) async fn join_snapshot(
    State(state): State<RegistryArc>,
    Path((sid, gid)): Path<(u64, u64)>,
    Json(req): Json<JoinGroupRequest>,
) -> Result<(StatusCode, Json<JoinGroupResult>), (StatusCode, Json<ErrorResponse>)> {
    let store = state
        .get_store(sid)
        .ok_or_else(|| err_json(StatusCode::NOT_FOUND, format!("store {sid} not found")))?;

    let _membership = store.membership_guard(gid).lock_owned().await;
    if let Some(group) = store.get_group(gid) {
        return if group.local_replica().id == req.replica_id {
            Ok((
                StatusCode::OK,
                Json(JoinGroupResult {
                    start: JoinStart::AlreadyJoined,
                    start_slot: group.local_replica().contiguous_applied(),
                }),
            ))
        } else {
            Err(err_json(
                StatusCode::CONFLICT,
                format!("group {gid} already exists with another replica in store {sid}"),
            ))
        };
    }
    // A replica whose journal is damaged is replaced under another id: what
    // it promised is lost, so its identity must not come back.
    let replacing = if let Some(given_up) = replica_to_give_up(&state, sid, gid).await? {
        if given_up == req.replica_id {
            return Err(err_json(
                StatusCode::CONFLICT,
                format!("replica {given_up} of group {gid} lost its journal and cannot join again"),
            ));
        }
        give_up_damaged_replica(&state, sid, gid, given_up, Some(req.replica_id)).await?;
        true
    } else {
        false
    };

    info!(
        s = sid,
        g = gid,
        replica = req.replica_id,
        peer_endpoint = %req.peer_endpoint,
        "joining PxGroup via snapshot pull"
    );
    let (group, reused) = group_to_join(&state, sid, gid, &req, replacing).await?;
    let imported = match reused {
        Some(coverage) => Ok(coverage),
        None => {
            group
                .join_via_snapshot_with_config(
                    &req.peer_endpoint,
                    state.config.server.snapshot_chunk_bytes,
                    state.config.server.snapshot_restart_attempts,
                    state.config.node.cluster_id.as_deref(),
                )
                .await
        }
    };
    let at_slot = match imported {
        Ok(at_slot) => at_slot,
        Err(error) => {
            abandon_join(&state, &group).await;
            return Err(err_json(
                StatusCode::BAD_GATEWAY,
                format!("snapshot join against {} failed: {error}", req.peer_endpoint),
            ));
        }
    };
    if let Err(error) = settle_joined(&store, &group, &req, sid, gid, at_slot).await {
        abandon_join(&state, &group).await;
        return Err(error);
    }

    // No remotes wired yet on either side -- same self-election hazard
    // `add_group` guards against, so defer the driver (see that handler's
    // comment for the full reasoning).
    store.add_group_without_election(group);

    info!(
        s = sid,
        g = gid,
        replica = req.replica_id,
        at_slot,
        "PxGroup joined via snapshot; remotes must be wired separately"
    );
    let start = if reused.is_some() {
        JoinStart::LocalTree
    } else {
        JoinStart::Snapshot
    };
    Ok((
        StatusCode::CREATED,
        Json(JoinGroupResult {
            start,
            start_slot: at_slot,
        }),
    ))
}

#[utoipa::path(
        delete,
        path = "/stores/{sid}/groups/{gid}",
        tag = "management",
        params(
            ("sid" = u64, Path, description = "Store id"),
            ("gid" = u64, Path, description = "Group id")
        ),
        responses(
            (status = 200, description = "Group removed"),
            (status = 404, description = "Store or group not found, or the replica the request names is not the one here", body = ErrorResponse),
            (status = 503, description = "Removal is waiting for accepted work or resource release", body = ErrorResponse)
        )
    )]
pub(super) async fn remove_group(
    State(state): State<RegistryArc>,
    Path((sid, gid)): Path<(u64, u64)>,
    headers: HeaderMap,
) -> Result<StatusCode, (StatusCode, Json<ErrorResponse>)> {
    let execution = super::system_bootstrap::begin(&state)?;
    let store = state
        .get_store(sid)
        .ok_or_else(|| err_json(StatusCode::NOT_FOUND, format!("store {sid} not found")))?;

    let membership = store.membership_guard(gid).lock_owned().await;
    if let Some(header) = headers.get("x-crowdb-deletion-revision") {
        let revision = header
            .to_str()
            .ok()
            .and_then(|v| v.parse::<u64>().ok())
            .ok_or_else(|| err_json(StatusCode::BAD_REQUEST, "invalid deletion revision"))?;
        let replica = headers
            .get("x-crowdb-replica-id")
            .and_then(|h| h.to_str().ok())
            .and_then(|v| v.parse::<u64>().ok())
            .ok_or_else(|| {
                err_json(
                    StatusCode::BAD_REQUEST,
                    "a deletion revision requires a replica id",
                )
            })?;
        verify_deletion(&state, sid, gid, replica, revision).await?;
    }
    // Load the group only after serializing membership changes. Otherwise a
    // request that waited behind a prior mutation could retain an old Arc and
    // then remove or overwrite the newly published topology.
    let Some(group) = store.get_group(gid) else {
        // A group that does not run because its journal is damaged holds no
        // membership epoch to check: its replica is removed as it is.
        if let Some(given_up) = replica_to_give_up(&state, sid, gid).await? {
            super::replica_ops::check_named_replica(&headers, given_up)?;
            info!(s = sid, g = gid, "removing a damaged PxGroup via management API");
            let timeout = Duration::from_millis(state.config.server.shutdown_timeout_ms);
            return super::runtime_shutdown::finish_removal(
                timeout,
                format!("remove damaged store {sid} group {gid}"),
                async move {
                    let (_execution, _membership) = (execution, membership);
                    give_up_damaged_replica(&state, sid, gid, given_up, None).await?;
                    Ok(StatusCode::OK)
                },
            )
            .await;
        }
        return Err(err_json(
            StatusCode::NOT_FOUND,
            format!("group {gid} not found in store {sid}"),
        ));
    };
    super::replica_ops::check_named_replica(&headers, group.local_replica().id)?;
    let expected_epoch = super::replica_ops::check_expected_epoch(&headers, group.membership_epoch())?;
    if expected_epoch == Some(group.membership_epoch()) {
        return Err(err_json(
            StatusCode::CONFLICT,
            format!(
                "membership epoch {} already has a different configuration",
                group.membership_epoch()
            ),
        ));
    }
    info!(s = sid, g = gid, "removing PxGroup via management API");
    // The request names the epoch that follows this replica's: the
    // membership change that installs it took the replica out of the group.
    if expected_epoch.is_some() {
        group.local_replica().leave_group();
    }
    super::runtime_shutdown::before_group_removal(&state, &group).await?;
    let closing = super::runtime_shutdown::tree_close(&group);
    let timeout = Duration::from_millis(state.config.server.shutdown_timeout_ms);
    super::runtime_shutdown::finish_removal(timeout, format!("remove store {sid} group {gid}"), async move {
        let (_execution, _membership) = (execution, membership);
        super::group_creation::retire(&state, sid, gid).await?;
        if !store.remove_group(gid) {
            return Err(err_json(
                StatusCode::NOT_FOUND,
                format!("group {gid} not found in store {sid}"),
            ));
        }
        drop(group);
        super::runtime_shutdown::wait_tree_close(closing).await?;
        // Removing the entry is the point from which the group is gone: a
        // crash after it leaves directories without an entry, which the
        // next restore deletes. The other order would leave an entry
        // without a journal, which reads as a journal that went missing.
        forget_group(&state, sid, gid).await?;
        remove_wal_and_engine_dirs(&state, sid, gid).await?;

        super::group_creation::finish_removal(&state, sid, gid).await?;

        info!(s = sid, g = gid, "PxGroup removed via management API");
        Ok(StatusCode::OK)
    })
    .await
}

#[utoipa::path(
        post,
        path = "/stores/{sid}/groups/{gid}/step-down",
        tag = "management",
        params(
            ("sid" = u64, Path, description = "Store id"),
            ("gid" = u64, Path, description = "Group id")
        ),
        request_body = StepDownRequest,
        responses(
            (status = 200, description = "Step-down attempted; `accepted` is false if this node was not leader", body = StepDownResult),
            (status = 404, description = "Store or group not found", body = ErrorResponse)
        )
    )]
pub(super) async fn step_down(
    State(state): State<RegistryArc>,
    Path((sid, gid)): Path<(u64, u64)>,
    Query(sync): Query<SyncQuery>,
    Json(body): Json<StepDownRequest>,
) -> Result<axum::response::Response, (StatusCode, Json<ErrorResponse>)> {
    let store = state
        .get_store(sid)
        .ok_or_else(|| err_json(StatusCode::NOT_FOUND, format!("store {sid} not found")))?;
    let group = store.get_group(gid).ok_or_else(|| {
        err_json(
            StatusCode::NOT_FOUND,
            format!("group {gid} not found in store {sid}"),
        )
    })?;

    let reply = group.step_down_if_leader(&body.reason);
    info!(
        s = sid,
        g = gid,
        accepted = reply.accepted,
        sync = sync.is_sync(),
        "step-down requested via management API"
    );

    if sync.is_sync() || !reply.accepted {
        // Synchronous mode, or step-down was not accepted (no async needed)
        return Ok(Json(StepDownResult {
            accepted: reply.accepted,
            current_term: reply.current_term,
            current_leader_id: reply.current_leader_id,
        })
        .into_response());
    }

    // Async mode: create operation, spawn leader-wait task, return 202
    let op_id = state.operations.create(
        OperationKind::StepDown,
        OperationTarget {
            store_id: sid,
            group_id: gid,
            replica_id: None,
        },
    );
    spawn_leader_wait(state, op_id, sid, gid, std::time::Duration::from_secs(10));

    Ok((
        StatusCode::ACCEPTED,
        Json(AsyncOperationResponse {
            operation_id: op_id,
            status: "pending".to_string(),
        }),
    )
        .into_response())
}

#[utoipa::path(
    get,
    path = "/stores/{sid}/groups/{gid}/ready",
    tag = "management",
    params(
        ("sid" = u64, Path, description = "Store id"),
        ("gid" = u64, Path, description = "Group id")
    ),
    responses(
        (status = 200, description = "Group is ready", body = ReadinessResponse),
        (status = 503, description = "Group is not ready", body = ReadinessResponse),
        (status = 404, description = "Store or group not found", body = ErrorResponse)
    )
)]
pub(super) async fn group_readiness(
    State(state): State<RegistryArc>,
    Path((sid, gid)): Path<(u64, u64)>,
) -> Result<(StatusCode, Json<ReadinessResponse>), (StatusCode, Json<ErrorResponse>)> {
    let store = state
        .get_store(sid)
        .ok_or_else(|| err_json(StatusCode::NOT_FOUND, format!("store {sid} not found")))?;
    let group = store.get_group(gid).ok_or_else(|| {
        err_json(
            StatusCode::NOT_FOUND,
            format!("group {gid} not found in store {sid}"),
        )
    })?;

    let status = group.status();
    let leader_id = status.leader_id;
    let local_applied = group.local_replica().contiguous_applied();

    let mut voting_count = 0u32;
    let mut reachable_count = 0u32;
    let max_applied = local_applied;
    let min_applied = local_applied;

    if group.local_replica().voting {
        voting_count += 1;
        if status.local_replica.status == crowdb_paxos_kv::cluster::status::StatusLevel::Ok {
            reachable_count += 1;
        }
    }

    for remote in &status.remotes {
        if remote.voting {
            voting_count += 1;
            if remote.status == crowdb_paxos_kv::cluster::status::StatusLevel::Ok {
                reachable_count += 1;
            }
        }
    }

    let lag = 0u64;

    let ready = leader_id != 0 && reachable_count > voting_count / 2;
    let reason = if leader_id == 0 {
        Some("no leader elected".to_string())
    } else if reachable_count <= voting_count / 2 {
        Some(format!("quorum not reachable: {reachable_count}/{voting_count}"))
    } else {
        None
    };

    let resp = ReadinessResponse {
        ready,
        leader_id,
        term: group.local_replica().current_term_snapshot(),
        voting_replicas: voting_count,
        reachable_replicas: reachable_count,
        max_applied_slot: max_applied,
        min_applied_slot: min_applied,
        lag,
        reason,
    };

    let code = if ready {
        StatusCode::OK
    } else {
        StatusCode::SERVICE_UNAVAILABLE
    };

    Ok((code, Json(resp)))
}

#[utoipa::path(
    get,
    path = "/operations/{id}",
    tag = "management",
    params(
        ("id" = u64, Path, description = "Operation id")
    ),
    responses(
        (status = 200, description = "Operation status", body = OperationResponse),
        (status = 404, description = "Operation not found", body = ErrorResponse)
    )
)]
pub(super) async fn get_operation(
    State(state): State<RegistryArc>,
    Path(id): Path<u64>,
) -> Result<Json<OperationResponse>, (StatusCode, Json<ErrorResponse>)> {
    match state.operations.get(id) {
        Some(op) => Ok(Json(op.into())),
        None => Err(err_json(
            StatusCode::NOT_FOUND,
            format!("operation {id} not found"),
        )),
    }
}

#[utoipa::path(
        post,
        path = "/stores/{sid}/groups/{gid}/flush",
        tag = "management",
        params(
            ("sid" = u64, Path, description = "Store id"),
            ("gid" = u64, Path, description = "Group id")
        ),
        request_body(content = Option<FlushRequest>, description = "Absent for an ordinary flush"),
        responses(
            (status = 200, description = "Local replica's L0 memtable drained into L1; with `persistent`, its durable coverage advanced to what it had applied", body = FlushResult),
            (status = 400, description = "The body is not a flush request", body = ErrorResponse),
            (status = 404, description = "Store or group not found on this node", body = ErrorResponse),
            (status = 503, description = "The flush or the persistence round failed", body = ErrorResponse)
        )
    )]
pub(super) async fn flush_group(
    State(state): State<RegistryArc>,
    Path((sid, gid)): Path<(u64, u64)>,
    body: axum::body::Bytes,
) -> Result<Json<FlushResult>, (StatusCode, Json<ErrorResponse>)> {
    let store = state
        .get_store(sid)
        .ok_or_else(|| err_json(StatusCode::NOT_FOUND, format!("store {sid} not found")))?;
    let group = store.get_group(gid).ok_or_else(|| {
        err_json(
            StatusCode::NOT_FOUND,
            format!("group {gid} not found in store {sid}"),
        )
    })?;
    let request = if body.is_empty() {
        FlushRequest::default()
    } else {
        serde_json::from_slice::<Option<FlushRequest>>(&body)
            .map_err(|error| err_json(StatusCode::BAD_REQUEST, format!("invalid flush request: {error}")))?
            .unwrap_or_default()
    };

    let durable_slot = if request.persistent {
        // The round runs to its end on this replica: a caller that goes
        // away does not cancel it.
        let round = tokio::spawn(
            async move { group.persist_on_request().await }.instrument(info_span!(
                "persist_on_request",
                s = sid,
                g = gid
            )),
        );
        round
            .await
            .map_err(|error| err_json(StatusCode::INTERNAL_SERVER_ERROR, error.to_string()))?
            .map_err(|error| err_json(StatusCode::SERVICE_UNAVAILABLE, error))?
    } else {
        let outcome = crowdb_paxos_kv::kv::flush_engine(group.local_replica().learner.engine_arc())
            .await
            .map_err(|error| err_json(StatusCode::SERVICE_UNAVAILABLE, error))?;
        outcome
            .status()
            .map_err(|error| err_json(StatusCode::SERVICE_UNAVAILABLE, error.to_owned()))?;
        group.local_replica().wal().map_or(0, |wal| wal.snapshot_slot())
    };
    Ok(Json(FlushResult {
        store_id: sid,
        group_id: gid,
        accepted: true,
        durable_slot,
    }))
}

#[utoipa::path(
        post,
        path = "/stores/{sid}/groups/{gid}/decide-through",
        tag = "management",
        params(
            ("sid" = u64, Path, description = "Store id"),
            ("gid" = u64, Path, description = "Group id")
        ),
        request_body = DecideThroughRequest,
        responses(
            (status = 200, description = "Where the leader stands on deciding every slot up to the boundary", body = DecideThroughResult),
            (status = 404, description = "Store or group not found on this node", body = ErrorResponse)
        )
    )]
pub(super) async fn decide_through(
    State(state): State<RegistryArc>,
    Path((sid, gid)): Path<(u64, u64)>,
    Json(body): Json<DecideThroughRequest>,
) -> Result<Json<DecideThroughResult>, (StatusCode, Json<ErrorResponse>)> {
    let store = state
        .get_store(sid)
        .ok_or_else(|| err_json(StatusCode::NOT_FOUND, format!("store {sid} not found")))?;
    let group = store.get_group(gid).ok_or_else(|| {
        err_json(
            StatusCode::NOT_FOUND,
            format!("group {gid} not found in store {sid}"),
        )
    })?;
    let outcome = group.decide_through(body.boundary_slot).await;
    Ok(Json(DecideThroughResult {
        leader: outcome != DecideThrough::NotLeader,
        done: outcome == DecideThrough::Done,
        contiguous_chosen: group.local_replica().contiguous_chosen(),
    }))
}

/// Response for `POST /stores/:sid/groups/:gid/wipe-user-data`.
/// Re-exported from `crowdb-protocol` so the client shares one type.
pub(super) type WipeResult = crowdb_protocol::mgmt::WipeResult;

/// `POST /stores/{sid}/groups/{gid}/wipe-user-data` — drop and recreate
/// the WAL + engine user data for the group on this node, preserving
/// group0 sysdata + store/group/replica topology.
///
/// Flow: resolve → failed-WAL reject → unwired no-op → step down if
/// leader → delete on-disk WAL + engine dirs → `create_group_with_wal_on_runtime`
/// (replays empty WAL → fresh state, restores remotes from
/// node-config) → quorum-1 self-election → `store.add_group` (replaces
/// old group, cancels old tenure, spawns fresh election driver). The
/// caller (`bench clean`) waits for re-election + health after wiping
/// every node.
#[utoipa::path(
    post,
    path = "/stores/{sid}/groups/{gid}/wipe-user-data",
    tag = "management",
    params(
        ("sid" = u64, Path, description = "Store id"),
        ("gid" = u64, Path, description = "Group id")
    ),
    responses(
        (status = 200, description = "User data wiped on this node", body = WipeResult),
        (status = 404, description = "Store or group not found", body = ErrorResponse),
        (status = 503, description = "WAL failed or wipe is waiting for accepted work or resource release", body = ErrorResponse)
    )
)]
pub(super) async fn wipe_user_data(
    State(state): State<RegistryArc>,
    Path((sid, gid)): Path<(u64, u64)>,
) -> Result<Json<WipeResult>, (StatusCode, Json<ErrorResponse>)> {
    let execution = super::system_bootstrap::begin(&state)?;
    let store = state
        .get_store(sid)
        .ok_or_else(|| err_json(StatusCode::NOT_FOUND, format!("store {sid} not found")))?;
    let membership = store.membership_guard(gid).lock_owned().await;

    let (replica_id, closing) = {
        let group = store.get_group(gid).ok_or_else(|| {
            err_json(
                StatusCode::NOT_FOUND,
                format!("group {gid} not found in store {sid}"),
            )
        })?;
        let rid = group.local_replica().id;

        // Reject a known-bad WAL before touching anything.
        if let Some(wal) = group.local_replica().wal() {
            if wal.is_failed() {
                return Err(err_json(
                    StatusCode::SERVICE_UNAVAILABLE,
                    "WAL failed — wipe not safe, redeploy",
                ));
            }
        } else {
            // Replica not yet wired — nothing to wipe.
            info!(
                s = sid,
                g = gid,
                "wipe-user-data: replica has no WAL wired — no-op"
            );
            return Ok(Json(WipeResult {
                store_id: sid,
                group_id: gid,
                accepted: false,
            }));
        }

        super::runtime_shutdown::before_group_removal(&state, &group).await?;

        // Step down if leader so the group stops accepting writes before
        // the data is destroyed. `accepted: false` (not leader) is fine.
        let step = group.step_down_if_leader("wipe-user-data");
        info!(
            s = sid,
            g = gid,
            stepped_down = step.accepted,
            "wipe-user-data: step-down before wipe"
        );
        (rid, super::runtime_shutdown::tree_close(&group))
    };
    let timeout = Duration::from_millis(state.config.server.shutdown_timeout_ms);
    super::runtime_shutdown::finish_removal(timeout, format!("wipe store {sid} group {gid}"), async move {
        let (_execution, _membership) = (execution, membership);
        if !store.remove_group(gid) {
            return Err(err_json(
                StatusCode::NOT_FOUND,
                format!("group {gid} not found in store {sid}"),
            ));
        }
        super::runtime_shutdown::wait_tree_close(closing).await?;
        remove_wal_and_engine_dirs(&state, sid, gid).await?;
        recreate_wiped_group(&state, &store, sid, gid, replica_id).await
    })
    .await
}

async fn recreate_wiped_group(
    state: &RegistryArc,
    store: &crowdb_paxos_kv::cluster::PxKvStore,
    sid: u64,
    gid: u64,
    replica_id: u64,
) -> Result<Json<WipeResult>, (StatusCode, Json<ErrorResponse>)> {
    // Recreate the group with a fresh WAL + engine. `create_group_with_wal_on_runtime`
    // replays the now-empty WAL (→ slot 0), creates fresh WalEngine +
    // engine, and `maybe_apply_persisted_config` restores the remote
    // membership from node-config.json (which the wipe did not touch).
    let new_group = crate::recovery::startup::create_group_with_wal_on_runtime(
        sid,
        gid,
        replica_id,
        PxLocalReplicaRole::Follower,
        &state.config,
        state.wal_backend.clone(),
        state.crowtree_store_kind,
        state.tree_runtime.clone(),
    )
    .await
    .map_err(|e| {
        err_json(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("wipe-user-data: failed to recreate group {gid} in store {sid}: {e}"),
        )
    })?;

    // quorum == 1 self-election (mirrors `add_group`): the election
    // driver spawned by `store.add_group` does not self-elect a
    // singleton fast enough for the caller's re-election wait, so
    // do it synchronously here.
    if new_group.quorum() == 1 {
        let current_term = new_group.local_replica().current_term_snapshot();
        // A replica that has not voted in its membership epoch yet.
        if current_term == membership_epoch_floor(new_group.membership_epoch())
            && new_group.local_replica().become_candidate(current_term + 1)
        {
            new_group
                .local_replica()
                .persist_current_vote()
                .await
                .map_err(|e| {
                    err_json(
                        StatusCode::INTERNAL_SERVER_ERROR,
                        format!("failed to persist the leader's vote: {e}"),
                    )
                })?;
            new_group.local_replica().become_leader();
        }
        new_group.stamp_proposing_term(new_group.local_replica().current_term_snapshot());
    }

    // Add the new group. remove_group was already called above, so there
    // is no prior to inherit from — the new group's fresh engine + WAL
    // are preserved.
    store.add_group(new_group);

    info!(
        s = sid,
        g = gid,
        "wipe-user-data: group recreated, election driver restarted"
    );
    Ok(Json(WipeResult {
        store_id: sid,
        group_id: gid,
        accepted: true,
    }))
}

/// The group a replica joins as and, when it starts from the Tree a lost
/// replica left on this node, the slot that Tree covers.
///
/// The Tree of a replica that lost its journal holds chosen values only.
/// The replica that replaces it starts from that Tree when the source still
/// holds the history after it, and imports a snapshot otherwise.
async fn group_to_join(
    state: &RegistryArc,
    sid: u64,
    gid: u64,
    req: &JoinGroupRequest,
    replacing: bool,
) -> Result<(crowdb_paxos_kv::cluster::group::PxGroup, Option<u64>), (StatusCode, Json<ErrorResponse>)> {
    let open = || joining_group(state, sid, gid, req.replica_id);
    let failed = |e: std::io::Error| {
        err_json(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("failed to create WAL-backed group {gid} in store {sid}: {e}"),
        )
    };
    let shared = matches!(
        state.wal_backend.as_ref(),
        crowdb_paxos_kv::wal::IoBackend::LocalHost(_)
    );
    let reset = || async {
        if shared {
            forget_group(state, sid, gid).await?;
        }
        remove_wal_and_engine_dirs(state, sid, gid).await
    };
    let group = match open().await {
        Ok(group) => group,
        // Mixed or missing shared-disk manifests and busy writers cannot authorize
        // an empty replacement. Only the failed Tree may be discarded here.
        Err(error)
            if replacing
                && (!shared
                    || (error.kind() == std::io::ErrorKind::InvalidData
                        && error.get_ref().is_some_and(
                            <dyn std::error::Error + Send + Sync>::is::<
                                crate::recovery::startup::TreeOpenError,
                            >,
                        ))) =>
        {
            reset().await?;
            open().await.map_err(failed)?
        }
        Err(error) => return Err(failed(error)),
    };
    let local = group.local_replica().contiguous_applied();
    if !replacing || local == 0 {
        return Ok((group, None));
    }
    if let Some(epoch) = reusable_tree(&group, req, local, state.config.node.cluster_id.as_deref()).await {
        group.set_membership_epoch(epoch);
        group.local_replica().restore_membership_epoch(epoch);
        info!(
            s = sid,
            g = gid,
            replica = req.replica_id,
            coverage = local,
            "joining from the local Tree; no snapshot is imported"
        );
        return Ok((group, Some(local)));
    }
    let closing = super::runtime_shutdown::tree_close(&group);
    let _ = group
        .shutdown(Duration::from_millis(state.config.server.shutdown_timeout_ms))
        .await;
    drop(group);
    super::runtime_shutdown::wait_tree_close(closing).await?;
    reset().await?;
    Ok((open().await.map_err(failed)?, None))
}

/// How many times the local Tree's live bytes the journal after its
/// coverage may be before catching up from the Tree costs more than
/// importing a snapshot. A first value, not measured.
const REUSE_JOURNAL_TO_TREE_LIMIT: u64 = 2;

/// Whether the replica starts from the Tree it holds, which covers the
/// slots up to `coverage`. Returns the membership epoch it then joins in.
/// It does when the source member still holds the history after
/// `coverage`, `coverage` is not below the boundary of the member's
/// epoch (no configuration judges a slot at or below its boundary), and
/// that history is not larger than twice the Tree. The Tree's size is
/// compared only when its summary is exact.
async fn reusable_tree(
    group: &crowdb_paxos_kv::cluster::group::PxGroup,
    req: &JoinGroupRequest,
    coverage: u64,
    cluster_id: Option<&str>,
) -> Option<u64> {
    if coverage < req.membership_boundary_slot {
        info!(
            coverage,
            boundary = req.membership_boundary_slot,
            "the local Tree ends below the membership boundary; a snapshot is imported"
        );
        return None;
    }
    let held = group
        .history_after_is_held(&req.peer_endpoint, coverage, cluster_id)
        .await
        .ok()??;
    if let Some(tree_bytes) = group.local_tree_live_bytes() {
        if held.journal_bytes > tree_bytes.saturating_mul(REUSE_JOURNAL_TO_TREE_LIMIT) {
            info!(
                coverage,
                journal_bytes = held.journal_bytes,
                tree_bytes,
                "the journal after the local Tree is more than twice its size; a snapshot is imported"
            );
            return None;
        }
    }
    Some(held.membership_epoch)
}

/// The group a joining replica starts as: its Tree, an empty journal, and
/// a local replica that does not vote.
async fn joining_group(
    state: &RegistryArc,
    sid: u64,
    gid: u64,
    replica_id: u64,
) -> std::io::Result<crowdb_paxos_kv::cluster::group::PxGroup> {
    crate::recovery::startup::create_joining_group_on_runtime(
        sid,
        gid,
        replica_id,
        &state.config,
        state.wal_backend.clone(),
        state.crowtree_store_kind,
        state.tree_runtime.clone(),
    )
    .await
}

/// Make a replica that has its starting point ready to be published: it
/// starts under the request's membership boundary, and what it imported,
/// its membership epoch, the boundary and its non-voting local replica are
/// durable.
async fn settle_joined(
    store: &std::sync::Arc<crowdb_paxos_kv::cluster::PxKvStore>,
    group: &crowdb_paxos_kv::cluster::group::PxGroup,
    req: &JoinGroupRequest,
    sid: u64,
    gid: u64,
    at_slot: u64,
) -> Result<(), (StatusCode, Json<ErrorResponse>)> {
    // The replica catches up in the members' membership epoch, under the
    // boundary that epoch was installed with. Like its members it judges no
    // slot at or below the boundary, so its starting point has to cover it.
    if at_slot < req.membership_boundary_slot {
        return Err(err_json(
            StatusCode::BAD_GATEWAY,
            format!(
                "snapshot join against {} starts at slot {at_slot}, below the membership boundary {}",
                req.peer_endpoint, req.membership_boundary_slot
            ),
        ));
    }
    group.set_membership_boundary_slot(req.membership_boundary_slot);
    // A member counts as holding the slots a membership change fixed only
    // when its Tree holds them durably. Persist the import before the
    // replica is wired, so the change that adds it does not wait for the
    // first maintenance pass.
    persist_import(group, at_slot).await.map_err(|error| {
        err_json(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("snapshot join of group {gid} in store {sid} could not be made durable: {error}"),
        )
    })?;
    // The frontier moved from 0 to `at_slot` (or further, if a concurrent
    // catch-up already advanced it) after `create_group_with_wal_on_runtime` computed
    // `next_slot` from a still-empty replica; recompute so a future
    // proposal (once this replica becomes leader-eligible) doesn't clash
    // with an already-applied slot.
    let next_slot = group
        .local_replica()
        .highest_seen_slot()
        .max(group.local_replica().last_chosen_slot())
        .max(group.local_replica().contiguous_applied())
        .saturating_add(1)
        .max(1);
    group.set_next_slot(next_slot);

    // The epoch, the boundary and the non-voting local replica are durable
    // before the group is published: a restart brings back the same replica.
    group.local_replica().set_endpoint(
        store
            .listen_addr()
            .unwrap_or_else(|| store.configured_listen_addr())
            .to_string(),
    );
    group.persist_config_strict().await.map_err(|error| {
        err_json(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("failed to persist the joining replica's configuration: {error}"),
        )
    })
}

/// Stop the group of a join that did not complete. It was never published.
async fn abandon_join(state: &RegistryArc, group: &crowdb_paxos_kv::cluster::group::PxGroup) {
    let _ = group
        .shutdown(Duration::from_millis(state.config.server.shutdown_timeout_ms))
        .await;
}

/// Checkpoint the Tree a snapshot was imported into and report its coverage
/// as this replica's durable slot.
async fn persist_import(
    group: &crowdb_paxos_kv::cluster::group::PxGroup,
    at_slot: u64,
) -> Result<(), String> {
    let report = crowdb_paxos_kv::kv::checkpoint_engine(group.local_replica().learner.engine_arc()).await?;
    report.status?;
    if !report.durable_committed || report.durable_coverage < at_slot {
        return Err(format!(
            "the checkpoint covers slot {}, the import reached slot {at_slot}",
            report.durable_coverage
        ));
    }
    if let Some(wal) = group.local_replica().wal() {
        wal.set_snapshot_slot(report.durable_coverage);
    }
    Ok(())
}

async fn replica_to_give_up(
    state: &RegistryArc,
    sid: u64,
    gid: u64,
) -> Result<Option<u64>, (StatusCode, Json<ErrorResponse>)> {
    crate::recovery::damaged::replica_to_give_up(state, sid, gid)
        .await
        .map_err(|error| {
            err_json(
                StatusCode::INTERNAL_SERVER_ERROR,
                format!("cannot inspect group {gid} of store {sid}: {error}"),
            )
        })
}

/// Give up the replica of a group whose journal is damaged. The journal is
/// renamed first and kept: from then on no restore reads it and the identity
/// cannot return. The Tree and the node's records of the group follow; with
/// `successor` the node keeps its ownership of the group for that replica id.
async fn give_up_damaged_replica(
    state: &RegistryArc,
    sid: u64,
    gid: u64,
    given_up: u64,
    successor: Option<u64>,
) -> Result<(), (StatusCode, Json<ErrorResponse>)> {
    crate::recovery::damaged::set_journal_aside(
        &state.wal_backend,
        &state.config.wal_root,
        sid,
        gid,
        given_up,
    )
    .await
    .map_err(|error| {
        err_json(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("failed to set the journal of group {gid} in store {sid} aside: {error}"),
        )
    })?;
    match successor {
        Some(replica) => super::group_creation::reassign(state, sid, gid, replica).await?,
        None => super::group_creation::retire(state, sid, gid).await?,
    }
    // The entry goes before the directories, as in `remove_group`.
    forget_group(state, sid, gid).await?;
    // The replica that takes the group over may start from the Tree.
    if successor.is_none() {
        remove_wal_and_engine_dirs(state, sid, gid).await?;
        super::group_creation::finish_removal(state, sid, gid).await?;
    }
    state.clear_damaged(sid, gid);
    Ok(())
}

/// Remove the group's entry from `node-config.json`: the node no longer
/// hosts a replica of it.
async fn forget_group(
    state: &RegistryArc,
    sid: u64,
    gid: u64,
) -> Result<(), (StatusCode, Json<ErrorResponse>)> {
    crowdb_paxos_kv::cluster::node_config::NodeConfigStore::new(&state.config.config_root)
        .remove_group(sid, gid)
        .await
        .map_err(|error| {
            err_json(
                StatusCode::INTERNAL_SERVER_ERROR,
                format!("failed to update node config: {error}"),
            )
        })
}

/// Delete the crowdb-tree engine dir and then the WAL segment dir (via
/// `IoBackend` so the mem-block backend is covered) for `(sid, gid)`.
/// `NotFound` is tolerated (fresh group never wrote).
async fn remove_wal_and_engine_dirs(
    state: &RegistryArc,
    sid: u64,
    gid: u64,
) -> Result<(), (StatusCode, Json<ErrorResponse>)> {
    crate::recovery::startup::remove_group_dirs(&state.wal_backend, &state.config, sid, gid)
        .await
        .map_err(|error| err_json(StatusCode::INTERNAL_SERVER_ERROR, error.to_string()))
}

async fn verify_deletion(
    state: &RegistryArc,
    sid: u64,
    gid: u64,
    replica: u64,
    revision: u64,
) -> Result<(), (StatusCode, Json<ErrorResponse>)> {
    use crowdb_paxos_kv_client::{Error, GroupOperationClient};
    if let Some(seeds) = crate::background::discovery::load(&state.config.config_root)
        .await
        .map_err(|e| err_json(StatusCode::SERVICE_UNAVAILABLE, e.to_string()))?
    {
        state.authority.set_mgmt_seeds(seeds);
    }
    if let Some(store) = state.get_store(0) {
        if let Some(group) = store.get_group(0) {
            // Bootstrap members can have no management seeds. A follower knows
            // the leader's native address; a local request can also be redirected.
            if let Some(endpoint) = group
                .leader_endpoint()
                .or_else(|| store.listen_addr().map(|addr| addr.to_string()))
            {
                state.authority.seed_leader(0, 0, endpoint);
            }
        }
    }
    GroupOperationClient::from_shared(state.authority.clone())
        .verify_deletion(sid, gid, replica, revision)
        .await
        .map_err(|e| {
            let status = if matches!(e, Error::OperationConflict { .. }) {
                StatusCode::CONFLICT
            } else {
                StatusCode::SERVICE_UNAVAILABLE
            };
            err_json(status, e.to_string())
        })
}
