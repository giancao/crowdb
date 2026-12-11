// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! Replica management endpoints: list, add, remove, batch-add remote replicas.

use axum::extract::{Path, State};
use axum::http::{HeaderMap, StatusCode};
use axum::Json;
use tracing::{debug, info};

use crowdb_paxos_kv::cluster::{group::PxGroup, paxos_kv_server::PaxosKvServer};
use crowdb_paxos_kv::paxos::MAX_MEMBERSHIP_EPOCH;
use crowdb_protocol::mgmt::{RemoteListResponse, RemoteReplicaInfo, TopologyResponse};

use super::{err_json, ErrorResponse, RegistryArc};
use crate::recovery::group_rebuild::{rebuild_group_with_new_remotes, rebuild_group_with_same_config};

#[utoipa::path(
        get,
        path = "/stores/{sid}/groups/{gid}/remotes",
        tag = "management",
        params(
            ("sid" = u64, Path, description = "Store id"),
            ("gid" = u64, Path, description = "Group id")
        ),
        responses(
            (status = 200, description = "Remote replicas", body = RemoteListResponse),
            (status = 404, description = "Store or group not found", body = ErrorResponse)
        )
    )]
pub(super) async fn list_remote_replicas(
    State(state): State<RegistryArc>,
    Path((sid, gid)): Path<(u64, u64)>,
) -> Result<Json<RemoteListResponse>, (StatusCode, Json<ErrorResponse>)> {
    let store = state
        .get_store(sid)
        .ok_or_else(|| err_json(StatusCode::NOT_FOUND, format!("store {sid} not found")))?;
    let group = store.get_group(gid).ok_or_else(|| {
        err_json(
            StatusCode::NOT_FOUND,
            format!("group {gid} not found in store {sid}"),
        )
    })?;
    let remotes: Vec<RemoteReplicaInfo> = group
        .remote_replica_info()
        .into_iter()
        .map(|(id, endpoint, voting)| RemoteReplicaInfo {
            replica_id: id,
            endpoint: endpoint.to_string(),
            voting,
        })
        .collect();

    Ok(Json(RemoteListResponse { remotes }))
}

#[utoipa::path(
        post,
        path = "/stores/{sid}/groups/{gid}/remotes",
        tag = "management",
        params(
            ("sid" = u64, Path, description = "Store id"),
            ("gid" = u64, Path, description = "Group id")
        ),
        request_body = Vec<RemoteReplicaInfo>,
        responses(
            (status = 200, description = "Remote replicas added; with the local replica's own entry, the local replica became a voting member"),
            (status = 400, description = "Invalid remote replica, or the local replica's entry without `voting: true` and a membership epoch", body = ErrorResponse),
            (status = 404, description = "Store or group not found", body = ErrorResponse)
        )
    )]
pub(super) async fn add_remote_replicas(
    State(state): State<RegistryArc>,
    Path((sid, gid)): Path<(u64, u64)>,
    headers: HeaderMap,
    Json(remotes): Json<Vec<RemoteReplicaInfo>>,
) -> Result<StatusCode, (StatusCode, Json<ErrorResponse>)> {
    if headers.contains_key(crowdb_protocol::mgmt::SYSTEM_INSTALL_CONDITION) {
        if (sid, gid) != (0, 0) {
            return Err(err_json(
                StatusCode::BAD_REQUEST,
                "install evidence applies only to Group 0",
            ));
        }
        return super::system_bootstrap::begin(&state)?
            .run(async move { apply_add(state, (sid, gid), headers, remotes).await })
            .await;
    }
    apply_add(state, (sid, gid), headers, remotes).await
}

async fn verify_install_condition(
    state: &RegistryArc,
    store: &crowdb_paxos_kv::cluster::px_kv_store::PxKvStore,
    headers: &HeaderMap,
) -> Result<(), super::system_bootstrap::ManagementError> {
    if let Some(condition) = headers.get(crowdb_protocol::mgmt::SYSTEM_INSTALL_CONDITION) {
        let current = super::system_bootstrap::read_install_evidence(state, store).await?;
        let digest = current
            .fingerprint()
            .map_err(|e| err_json(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
        let boundary = check_boundary_slot(headers, current.boundary)?.unwrap_or(0);
        if current.durable_slot < boundary || condition.as_bytes() != digest.as_bytes() {
            return Err(err_json(
                StatusCode::CONFLICT,
                "Group 0 identity, membership or applied evidence changed; collect evidence again",
            ));
        }
    }
    Ok(())
}

async fn apply_add(
    state: RegistryArc,
    (sid, gid): (u64, u64),
    headers: HeaderMap,
    remotes: Vec<RemoteReplicaInfo>,
) -> Result<StatusCode, super::system_bootstrap::ManagementError> {
    let store = state
        .get_store(sid)
        .ok_or_else(|| err_json(StatusCode::NOT_FOUND, format!("store {sid} not found")))?;
    let guard = store.membership_guard(gid);
    let _membership = guard.lock().await;
    verify_install_condition(&state, &store, &headers).await?;
    // Resolve the group after taking the membership guard. A concurrent
    // membership mutation may have published a replacement while this
    // request was waiting; continuing with the earlier Arc would apply the
    // update to stale topology and can overwrite the newer membership.
    let group = store.get_group(gid).ok_or_else(|| {
        err_json(
            StatusCode::NOT_FOUND,
            format!("group {gid} not found in store {sid}"),
        )
    })?;
    let (expected_epoch, boundary) = install_headers(&headers, &group)?;

    // The local replica's own entry belongs to one request only: the install
    // that promotes a joining replica. It votes from the membership epoch
    // that request installs. The entry's endpoint is not used.
    let local_id = group.local_replica().id;
    let (local, remotes): (Vec<_>, Vec<_>) = remotes.into_iter().partition(|r| r.replica_id == local_id);
    let promote_local = !local.is_empty();
    if promote_local && (expected_epoch.is_none() || local.iter().any(|r| !r.voting)) {
        return Err(err_json(
            StatusCode::BAD_REQUEST,
            format!(
                "local replica {local_id} is named only by the install that makes it a voting member: \
                 `voting: true` with a membership epoch"
            ),
        ));
    }
    if expected_epoch == Some(group.membership_epoch()) {
        if remotes_match_existing(&group, &remotes) && (!promote_local || group.local_replica().voting) {
            return Ok(StatusCode::OK);
        }
        return Err(err_json(
            StatusCode::CONFLICT,
            format!(
                "membership epoch {} already has a different configuration",
                group.membership_epoch()
            ),
        ));
    }

    debug!(
        s = sid,
        g = gid,
        count = remotes.len(),
        promote_local,
        "adding remote replicas via management API"
    );
    for r in &remotes {
        debug!(
            s = sid,
            g = gid,
            remote_id = r.replica_id,
            endpoint = %r.endpoint,
            voting = r.voting,
            "adding remote replica"
        );
    }
    let new_remotes: Vec<(u64, String, bool)> = remotes
        .iter()
        .map(|r| (r.replica_id, r.endpoint.clone(), r.voting))
        .collect();
    let mut new_group = rebuild_group_with_new_remotes(&group, &new_remotes, true);
    if promote_local {
        new_group.set_local_voting(true);
    }
    if let Some(epoch) = expected_epoch {
        new_group.set_membership_epoch(epoch);
    }
    if let Some(boundary) = boundary {
        new_group.set_membership_boundary_slot(boundary);
    }
    new_group.local_replica().set_endpoint(
        store
            .listen_addr()
            .unwrap_or_else(|| store.configured_listen_addr())
            .to_string(),
    );
    if let Err(error) = new_group.persist_config_strict().await {
        return Err(err_json(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("failed to persist membership before publication: {error}"),
        ));
    }
    let _ = crate::recovery::member_routes::apply(&new_group, &state.config.config_root, sid);
    store.add_group(new_group);

    info!(
        s = sid,
        g = gid,
        count = remotes.len(),
        promote_local,
        "remote replicas added via management API"
    );
    Ok(StatusCode::OK)
}

#[utoipa::path(
        delete,
        path = "/stores/{sid}/groups/{gid}/remotes/{rid}",
        tag = "management",
        params(
            ("sid" = u64, Path, description = "Store id"),
            ("gid" = u64, Path, description = "Group id"),
            ("rid" = u64, Path, description = "Remote replica id")
        ),
        responses(
            (status = 200, description = "Remote replica removed"),
            (status = 400, description = "Local replica cannot be removed as remote", body = ErrorResponse),
            (status = 404, description = "Store, group, or remote replica not found", body = ErrorResponse)
        )
    )]
pub(super) async fn remove_remote_replica(
    State(state): State<RegistryArc>,
    Path((sid, gid, rid)): Path<(u64, u64, u64)>,
    headers: HeaderMap,
) -> Result<StatusCode, (StatusCode, Json<ErrorResponse>)> {
    let store = state
        .get_store(sid)
        .ok_or_else(|| err_json(StatusCode::NOT_FOUND, format!("store {sid} not found")))?;
    let membership_guard = store.membership_guard(gid);
    let _membership_guard = membership_guard.lock().await;
    let group = store.get_group(gid).ok_or_else(|| {
        err_json(
            StatusCode::NOT_FOUND,
            format!("group {gid} not found in store {sid}"),
        )
    })?;
    let (expected_epoch, boundary) = install_headers(&headers, &group)?;

    let local_id = group.local_replica().id;
    if rid == local_id {
        return Err(err_json(
            StatusCode::BAD_REQUEST,
            "cannot remove local replica; local replicas are managed with the group",
        ));
    }

    // Check if remote exists
    let exists = group.remote_replica_info().iter().any(|(id, _, _)| *id == rid);
    if !exists {
        if expected_epoch == Some(group.membership_epoch()) {
            return Ok(StatusCode::OK);
        }
        return Err(err_json(
            StatusCode::NOT_FOUND,
            format!("remote replica {rid} not found in group {gid}"),
        ));
    }
    if expected_epoch == Some(group.membership_epoch()) {
        return Err(err_json(
            StatusCode::CONFLICT,
            format!(
                "membership epoch {} already has a different configuration",
                group.membership_epoch()
            ),
        ));
    }

    info!(
        s = sid,
        g = gid,
        remote_id = rid,
        "removing remote replica via management API"
    );
    // Reconstruct group without this remote, preserving voting flags.
    // Carry every existing remote over verbatim (bulk, non-bumping
    // `set_remote_replicas`, including `rid` itself for now), then remove
    // `rid` through the bump-aware `remove_remote_replica` -- see the
    // matching comment in `add_remote_replicas` for why a loop of
    // `add_remote_replica` calls over the *surviving* members would bump
    // the epoch once per survivor instead of once for the actual removal.
    let mut new_group = rebuild_group_with_same_config(&group);
    new_group.set_remote_replicas(crate::recovery::group_rebuild::carried_remotes(&group));
    new_group.remove_remote_replica(rid);
    if let Some(epoch) = expected_epoch {
        new_group.set_membership_epoch(epoch);
    }
    if let Some(boundary) = boundary {
        new_group.set_membership_boundary_slot(boundary);
    }
    new_group.local_replica().set_endpoint(
        store
            .listen_addr()
            .unwrap_or_else(|| store.configured_listen_addr())
            .to_string(),
    );
    if let Err(error) = new_group.persist_config_strict().await {
        return Err(err_json(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("failed to persist membership before publication: {error}"),
        ));
    }
    let _ = crate::recovery::member_routes::apply(&new_group, &state.config.config_root, sid);
    store.add_group(new_group);

    info!(
        s = sid,
        g = gid,
        remote_id = rid,
        "remote replica removed via management API"
    );
    Ok(StatusCode::OK)
}

#[utoipa::path(
        post,
        path = "/stores/{sid}/groups/{gid}/remotes/batch",
        tag = "management",
        params(
            ("sid" = u64, Path, description = "Store id"),
            ("gid" = u64, Path, description = "Group id")
        ),
        request_body = TopologyResponse,
        responses(
            (status = 200, description = "Remote replicas added from topology"),
            (status = 404, description = "Store or group not found", body = ErrorResponse)
        )
    )]
pub(super) async fn batch_add_remote_replicas(
    State(state): State<RegistryArc>,
    Path((sid, gid)): Path<(u64, u64)>,
    headers: HeaderMap,
    Json(topology): Json<TopologyResponse>,
) -> Result<StatusCode, (StatusCode, Json<ErrorResponse>)> {
    let store = state
        .get_store(sid)
        .ok_or_else(|| err_json(StatusCode::NOT_FOUND, format!("store {sid} not found")))?;
    let membership_guard = store.membership_guard(gid);
    let _membership_guard = membership_guard.lock().await;
    let group = store.get_group(gid).ok_or_else(|| {
        err_json(
            StatusCode::NOT_FOUND,
            format!("group {gid} not found in store {sid}"),
        )
    })?;
    let (expected_epoch, boundary) = install_headers(&headers, &group)?;

    let local_id = group.local_replica().id;
    let mut new_remotes = Vec::new();

    for topo_store in &topology.stores {
        let Some(addr) = topo_store.listen_addr.as_ref() else {
            continue;
        };
        let addr = addr.clone();
        for topo_group in &topo_store.groups {
            if topo_group.group_id == gid && topo_group.local_replica_id != local_id {
                new_remotes.push(RemoteReplicaInfo {
                    replica_id: topo_group.local_replica_id,
                    endpoint: addr.clone(),
                    voting: true,
                });
            }
        }
    }

    if new_remotes.is_empty() {
        info!(s = sid, g = gid, "batch add remotes: no new remotes to add");
        return Ok(StatusCode::OK);
    }
    if expected_epoch == Some(group.membership_epoch()) {
        if remotes_match_existing(&group, &new_remotes) {
            return Ok(StatusCode::OK);
        }
        return Err(err_json(
            StatusCode::CONFLICT,
            format!(
                "membership epoch {} already has a different configuration",
                group.membership_epoch()
            ),
        ));
    }

    debug!(
        s = sid,
        g = gid,
        count = new_remotes.len(),
        "batch adding remote replicas via management API"
    );
    for r in &new_remotes {
        debug!(
            s = sid,
            g = gid,
            remote_id = r.replica_id,
            endpoint = %r.endpoint,
            voting = r.voting,
            "batch adding remote replica"
        );
    }
    let remotes_tuple: Vec<(u64, String, bool)> = new_remotes
        .iter()
        .map(|r| (r.replica_id, r.endpoint.clone(), r.voting))
        .collect();
    let new_group = rebuild_group_with_new_remotes(&group, &remotes_tuple, true);
    let new_group = new_group;
    if let Some(epoch) = expected_epoch {
        new_group.set_membership_epoch(epoch);
    }
    if let Some(boundary) = boundary {
        new_group.set_membership_boundary_slot(boundary);
    }
    new_group.local_replica().set_endpoint(
        store
            .listen_addr()
            .unwrap_or_else(|| store.configured_listen_addr())
            .to_string(),
    );
    if let Err(error) = new_group.persist_config_strict().await {
        return Err(err_json(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("failed to persist membership before publication: {error}"),
        ));
    }
    let _ = crate::recovery::member_routes::apply(&new_group, &state.config.config_root, sid);
    store.add_group(new_group);

    info!(
        s = sid,
        g = gid,
        count = new_remotes.len(),
        "batch remote replicas added via management API"
    );
    Ok(StatusCode::OK)
}

const MEMBERSHIP_EPOCH_HEADER: &str = "x-crowdb-membership-epoch";

pub(super) fn check_expected_epoch(
    headers: &HeaderMap,
    actual: u64,
) -> Result<Option<u64>, (StatusCode, Json<ErrorResponse>)> {
    let Some(value) = headers.get(MEMBERSHIP_EPOCH_HEADER) else {
        return Ok(None);
    };
    let expected = value
        .to_str()
        .ok()
        .and_then(|value| value.parse::<u64>().ok())
        .ok_or_else(|| err_json(StatusCode::BAD_REQUEST, "invalid membership epoch header"))?;
    // The epoch is the high half of the election term.
    if expected > MAX_MEMBERSHIP_EPOCH {
        return Err(err_json(
            StatusCode::BAD_REQUEST,
            format!("membership epoch {expected} exceeds {MAX_MEMBERSHIP_EPOCH}"),
        ));
    }
    // A freshly-created replacement replica has no persisted peers yet, so
    // it can legitimately join an already-advanced authority epoch. The
    // endpoint callers pass the complete successor from Group 0; retain a
    // narrow bootstrap allowance for a newly-created replica (the supported
    // membership size is at most seven voters) while still rejecting
    // arbitrary jumps such as stale requests with epoch 99.
    if expected != actual
        && expected != actual.saturating_add(1)
        && !(actual == 0 && (2..=8).contains(&expected))
    {
        return Err(err_json(
            StatusCode::CONFLICT,
            format!("membership epoch conflict: expected {expected}, actual {actual}"),
        ));
    }
    Ok(Some(expected))
}

const REPLICA_ID_HEADER: &str = "x-crowdb-replica-id";

/// A removal that names the replica it means removes that replica only:
/// one that arrives late, or at the wrong node, finds another replica of
/// the group here and removes nothing. The named replica is not on this
/// node, which the caller hears as it hears a group that is gone.
pub(super) fn check_named_replica(
    headers: &HeaderMap,
    local_replica_id: u64,
) -> Result<(), (StatusCode, Json<ErrorResponse>)> {
    let Some(value) = headers.get(REPLICA_ID_HEADER) else {
        return Ok(());
    };
    let named = value
        .to_str()
        .ok()
        .and_then(|value| value.parse::<u64>().ok())
        .ok_or_else(|| err_json(StatusCode::BAD_REQUEST, "invalid replica id header"))?;
    if named != local_replica_id {
        return Err(err_json(
            StatusCode::NOT_FOUND,
            format!("replica {named} is not on this node: the replica here is {local_replica_id}"),
        ));
    }
    Ok(())
}

const MEMBERSHIP_BOUNDARY_HEADER: &str = "x-crowdb-membership-boundary-slot";

fn install_headers(
    headers: &HeaderMap,
    group: &PxGroup,
) -> Result<(Option<u64>, Option<u64>), super::system_bootstrap::ManagementError> {
    let epoch = group.membership_epoch();
    let current = group.membership_boundary_slot();
    let expected = check_expected_epoch(headers, epoch)?;
    let boundary = check_boundary_slot(headers, current)?;
    if expected == Some(epoch) && boundary.is_some_and(|slot| slot != current) {
        return Err(err_json(
            StatusCode::CONFLICT,
            format!("membership epoch {epoch} is already installed with boundary {current}"),
        ));
    }
    Ok((expected, boundary))
}

/// The boundary that comes with the epoch being installed: the highest slot
/// an earlier configuration may have decided. It never moves back.
fn check_boundary_slot(
    headers: &HeaderMap,
    current: u64,
) -> Result<Option<u64>, (StatusCode, Json<ErrorResponse>)> {
    let Some(value) = headers.get(MEMBERSHIP_BOUNDARY_HEADER) else {
        return Ok(None);
    };
    let boundary = value
        .to_str()
        .ok()
        .and_then(|value| value.parse::<u64>().ok())
        .ok_or_else(|| err_json(StatusCode::BAD_REQUEST, "invalid membership boundary header"))?;
    if boundary < current {
        return Err(err_json(
            StatusCode::CONFLICT,
            format!("membership boundary {boundary} is below the installed boundary {current}"),
        ));
    }
    Ok(Some(boundary))
}

fn remotes_match_existing(group: &PxGroup, remotes: &[RemoteReplicaInfo]) -> bool {
    let existing = group.remote_replica_info();
    remotes.iter().all(|requested| {
        existing.iter().any(|(id, endpoint, voting)| {
            *id == requested.replica_id
                && *endpoint == requested.endpoint.as_str()
                && *voting == requested.voting
        })
    })
}
