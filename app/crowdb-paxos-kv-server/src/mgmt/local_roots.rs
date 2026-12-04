// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

use std::sync::Arc;

use axum::{
    extract::{Path, State},
    http::StatusCode,
    Json,
};
use crowdb_paxos_kv::cluster::{group::PxGroup, local_replica::PxLocalReplicaRole, px_kv_store::PxKvStore};
use crowdb_paxos_kv::kv::{CrowdbTreeEngine, CrowdbTreeStoreKind};
use crowdb_paxos_kv::wal::replay::journal_damage;
use crowdb_protocol::mgmt::LocalRootInfo;
use crowdb_tree_ffi::{Config, Crowdbtree, CtError, PageStore};

use super::{err_json, runtime_shutdown, system_bootstrap, system_bootstrap::ManagementError, RegistryArc};
use crate::recovery::{
    damaged::{unix_ms, DamagedGroup, RecoveryFailure},
    startup,
};

#[derive(Clone, Copy)]
struct Target {
    sid: u64,
    gid: u64,
    rid: u64,
}

impl Target {
    fn store(self, state: &RegistryArc) -> Result<Arc<PxKvStore>, ManagementError> {
        state
            .get_store(self.sid)
            .ok_or_else(|| err_json(StatusCode::NOT_FOUND, "store not found"))
    }

    fn locate(
        self,
        state: &RegistryArc,
        store: &PxKvStore,
    ) -> Result<(Option<Arc<PxGroup>>, Option<DamagedGroup>), ManagementError> {
        let group = store.get_group(self.gid);
        let damaged = state.damaged_group(self.sid, self.gid);
        let id = group
            .as_ref()
            .map(|g| g.local_replica().id)
            .or_else(|| damaged.as_ref().map(|g| g.replica_id));
        if id != Some(self.rid) {
            return Err(err_json(
                StatusCode::NOT_FOUND,
                "specified replica is not hosted here",
            ));
        }
        Ok((group, damaged))
    }

    fn options(
        self,
        state: &RegistryArc,
        medium: Option<Arc<PageStore>>,
        offline: bool,
    ) -> Result<Config, ManagementError> {
        let path = startup::store_crowdb_tree_path(&state.config.data_root, self.sid, self.gid);
        let mut opt = startup::local_tree_options(
            &state.config,
            &path,
            self.sid,
            self.gid,
            state.crowtree_store_kind,
            state.tree_runtime.clone(),
        );
        opt.page_store = match (&*state.wal_backend, medium) {
            (crowdb_paxos_kv::wal::IoBackend::LocalHost(host), None) if offline => Some(
                host.offline_tree(self.sid, self.gid)
                    .map_err(|e| err_json(StatusCode::SERVICE_UNAVAILABLE, e.to_string()))?,
            ),
            (_, medium) => medium,
        };
        Ok(opt)
    }
}

fn handle(group: &PxGroup) -> Result<Arc<Crowdbtree>, ManagementError> {
    group
        .local_replica()
        .learner
        .engine()
        .as_any()
        .downcast_ref::<CrowdbTreeEngine>()
        .map(CrowdbTreeEngine::handle)
        .ok_or_else(|| err_json(StatusCode::BAD_REQUEST, "replica has no Local Tree"))
}

async fn blocking<T: Send + 'static>(
    op: impl FnOnce() -> Result<T, CtError> + Send + 'static,
) -> Result<T, ManagementError> {
    tokio::task::spawn_blocking(op)
        .await
        .map_err(|e| err_json(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?
        .map_err(|e| {
            err_json(
                match e {
                    CtError::NotFound => StatusCode::NOT_FOUND,
                    CtError::Corruption => StatusCode::UNPROCESSABLE_ENTITY,
                    CtError::InvalidArgument | CtError::NotSupported => StatusCode::BAD_REQUEST,
                    _ => StatusCode::SERVICE_UNAVAILABLE,
                },
                e.to_string(),
            )
        })
}

async fn inspect(
    state: RegistryArc,
    target: Target,
    sequence: Option<u64>,
) -> Result<Vec<LocalRootInfo>, ManagementError> {
    let store = target.store(&state)?;
    let membership = store.membership_guard(target.gid).lock_owned().await;
    let (group, damaged) = target.locate(&state, &store)?;
    let tree = group.as_deref().map(handle).transpose()?;
    let options = target.options(&state, damaged.and_then(|g| g.medium), tree.is_none())?;
    let execution = if tree.is_none() {
        Some(system_bootstrap::begin(&state)?)
    } else {
        None
    };
    let rows = blocking(move || {
        let _guards = (membership, execution);
        match (tree, sequence) {
            (Some(tree), Some(seq)) => tree.check_open_root(seq).map(|()| Vec::new()),
            (Some(tree), None) => tree.list_open_roots(),
            (None, Some(seq)) => Crowdbtree::check_local_root(&options, seq).map(|()| Vec::new()),
            (None, None) => Crowdbtree::list_local_roots(&options),
        }
    })
    .await?;
    Ok(rows
        .into_iter()
        .map(|r| LocalRootInfo {
            snapshot_seq: r.snapshot_seq,
            last_applied_slot: r.last_applied_slot,
            commit_time_ms: r.commit_time_ms,
        })
        .collect())
}

#[utoipa::path(get, path = "/stores/{sid}/groups/{gid}/replicas/{rid}/roots",
    responses((status = 200, body = [LocalRootInfo])))]
pub(super) async fn list(
    State(state): State<RegistryArc>,
    Path((sid, gid, rid)): Path<(u64, u64, u64)>,
) -> Result<Json<Vec<LocalRootInfo>>, ManagementError> {
    inspect(state, Target { sid, gid, rid }, None).await.map(Json)
}

#[utoipa::path(get, path = "/stores/{sid}/groups/{gid}/replicas/{rid}/roots/{sequence}/check",
    responses((status = 200, description = "Retained root verified")))]
pub(super) async fn check(
    State(state): State<RegistryArc>,
    Path((sid, gid, rid, sequence)): Path<(u64, u64, u64, u64)>,
) -> Result<Json<()>, ManagementError> {
    inspect(state, Target { sid, gid, rid }, Some(sequence)).await?;
    Ok(Json(()))
}

#[utoipa::path(post, path = "/stores/{sid}/groups/{gid}/replicas/{rid}/roots/{sequence}/latest",
    responses((status = 204, description = "Selected root published and replica restarted")))]
pub(super) async fn select(
    State(state): State<RegistryArc>,
    Path((sid, gid, rid, sequence)): Path<(u64, u64, u64, u64)>,
) -> Result<StatusCode, ManagementError> {
    system_bootstrap::begin(&state)?
        .run(select_root(state, Target { sid, gid, rid }, sequence))
        .await
}

async fn select_root(
    state: RegistryArc,
    target: Target,
    sequence: u64,
) -> Result<StatusCode, ManagementError> {
    let Target { sid, gid, rid } = target;
    let store = target.store(&state)?;
    let _membership = store.membership_guard(gid).lock_owned().await;
    let (group, damaged) = target.locate(&state, &store)?;
    let persisted = crate::recovery::restore::persisted_replica_id(&state.config.config_root, sid, gid)
        .await
        .map_err(|e| err_json(StatusCode::SERVICE_UNAVAILABLE, e.to_string()))?;
    if persisted != Some(rid) {
        return Err(err_json(
            StatusCode::CONFLICT,
            "persisted replica identity changed",
        ));
    }
    let mut medium = damaged.as_ref().and_then(|g| g.medium.clone());
    if let Some(group) = group {
        let tree = handle(&group)?;
        let memory = state.crowtree_store_kind == CrowdbTreeStoreKind::Mem;
        medium = blocking(move || {
            tree.check_open_root(sequence)?;
            memory
                .then(|| tree.retain_mem_page_store().map(Arc::new))
                .transpose()
        })
        .await?;
        runtime_shutdown::before_group_removal(&state, &group).await?;
        group.step_down_if_leader("select Local Tree root");
        let closing = runtime_shutdown::tree_close(&group);
        store.remove_group(gid);
        drop(group);
        if let Err(error) = runtime_shutdown::wait_tree_close(closing).await {
            state.add_damaged(&DamagedGroup {
                store_id: sid,
                group_id: gid,
                replica_id: rid,
                failure: RecoveryFailure::Tree,
                reason: error.1.error.clone(),
                detected_unix_ms: unix_ms(),
                medium,
            });
            return Err(error);
        }
    }

    let options = target.options(&state, medium.clone(), true)?;
    let selection = blocking(move || Crowdbtree::set_latest_local_root(&options, sequence)).await;
    if let Some(prior) = damaged {
        selection?;
        if prior.failure == RecoveryFailure::Journal {
            return Err(err_json(
                StatusCode::CONFLICT,
                "root selected; damaged journal still requires replica replacement",
            ));
        }
    } else if let Err(error) = selection {
        if let Err((status, restart_error)) = restart(&state, &store, target, medium).await {
            return Err(err_json(
                status,
                format!(
                    "selection failed: {}; replica restart failed: {}",
                    error.1.error, restart_error.error
                ),
            ));
        }
        return Err(error);
    }
    restart(&state, &store, target, medium)
        .await
        .map_err(|(status, error)| {
            err_json(
                status,
                format!(
                    "root {sequence} selected; replica restart failed: {}",
                    error.error
                ),
            )
        })?;
    Ok(StatusCode::NO_CONTENT)
}

async fn restart(
    state: &RegistryArc,
    store: &PxKvStore,
    target: Target,
    medium: Option<Arc<PageStore>>,
) -> Result<(), ManagementError> {
    let Target { sid, gid, rid } = target;
    match startup::create_group(
        sid,
        gid,
        rid,
        PxLocalReplicaRole::Follower,
        &state.config,
        state.wal_backend.clone(),
        state.crowtree_store_kind,
        state.tree_runtime.clone(),
        true,
        medium.clone(),
    )
    .await
    {
        Ok(group) => {
            store.add_group(group);
            state.clear_damaged(sid, gid);
            Ok(())
        }
        Err(error) => {
            let (failure, reason) = journal_damage(&error).map_or_else(
                || (RecoveryFailure::Tree, format!("replica restart: {error}")),
                |damage| (RecoveryFailure::Journal, damage.summary()),
            );
            state.add_damaged(&DamagedGroup {
                store_id: sid,
                group_id: gid,
                replica_id: rid,
                failure,
                reason: reason.clone(),
                detected_unix_ms: unix_ms(),
                medium,
            });
            Err(err_json(StatusCode::SERVICE_UNAVAILABLE, reason))
        }
    }
}
